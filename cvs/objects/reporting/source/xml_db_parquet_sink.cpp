/*
 * Copyright 2026 KAIST IAM Group.
 * Distributed as open-source under the terms of the Educational Community
 * License version 2.0 (ECL 2.0). http://www.opensource.org/licenses/ecl2.php
 */

/*!
 * \file xml_db_parquet_sink.cpp
 * \ingroup Objects
 * \brief XMLDBParquetSink class source file.
 * \details Writes the XML stream of the XMLDBOutputter as a gcam-compact-nodes-v1
 *          store: one node file sorted by (tag, region, id), one lookup file with
 *          the elements that have children sorted by id, dataset.json per scenario
 *          and collection.json per store.
 *
 *          Row rules. Each element is one row; ids are document (preorder) order.
 *          The document is the one BaseX stores from the same stream with its CHOP
 *          option: text is trimmed of XML whitespace and whitespace-only text is
 *          dropped. From that document the rows follow the BaseX-to-Parquet
 *          converter exactly: name, type and unit are columns; year and vintage are
 *          int16 columns when they are canonical integers, otherwise they join the
 *          other attributes; the other attributes are kept as a JSON object in
 *          document order (Python json.dumps form) and all attribute names in
 *          attr_order; numeric text is stored in value and the text is kept in text
 *          only when it differs from Python's repr() of that value; region is the
 *          name of the depth-2 ancestor when that ancestor is a region element;
 *          level3-5 are the names of the ancestors at those depths; d2-d5_id are
 *          the ancestor ids; end_id is the id after the last descendant.
 *
 *          Memory and time. The model hands the XML over in 1 MB chunks to a
 *          parsing thread, so writing and reading the XML overlap. Rows are emitted
 *          in id order (an element is emitted at its first child or, without
 *          children, at its end), held in segments of bounded size and spilled to
 *          temporary files: each (tag, region) run of a segment is compressed in one
 *          piece with its own copy of the strings it uses. The end_id of an element
 *          still open when its segment is spilled is recorded and patched while
 *          merging. The merge reads the pieces one at a time in (tag, region, id)
 *          order and writes both Parquet files at the same time, each encoding its
 *          columns in parallel.
 *
 *          This file needs C++20 (the Arrow headers) and is compiled only when
 *          __HAVE_PARQUETDB__ is on; its header exposes no Arrow types, so the rest
 *          of GCAM stays C++17.
 */

#include "util/base/include/definitions.h"

#if( __HAVE_PARQUETDB__ )

#include "reporting/include/xml_db_parquet_sink.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <condition_variable>
#include <deque>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <limits>
#include <map>
#include <mutex>
#include <numeric>
#include <ostream>
#include <random>
#include <set>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <arrow/util/compression.h>
#include <arrow/util/value_parsing.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace fs = std::filesystem;

namespace {

// ---------------------------------------------------------------------------
// Format and writer constants.
// ---------------------------------------------------------------------------

const char* const NODE_FORMAT = "gcam-compact-nodes-v1";
const char* const COLLECTION_FORMAT = "gcam-compact-collection-v1";
const int64_t NODE_ROW_GROUP_ROWS = 65536;
const int64_t LOOKUP_ROW_GROUP_ROWS = 16384;
const int PARQUET_ZSTD_LEVEL = 6;
const int SPILL_ZSTD_LEVEL = 1;   // temporary files: fast Zstandard, one call per block
const size_t SEGMENT_ROWS = size_t( 1 ) << 19;
const size_t SEGMENT_ARENA_BYTES = size_t( 3 ) << 30;
const int32_t MAX_ID = 2147483647;

// Node file column positions (gcam-compact-nodes-v1 order).
enum NodeColumn {
    COL_PARENT = 0, COL_DEPTH, COL_TAG, COL_NAME, COL_TYPE, COL_YEAR, COL_VINTAGE, COL_UNIT,
    COL_OTHER_ATTRS, COL_ATTR_ORDER, COL_VALUE, COL_TEXT, COL_REGION, COL_LEVEL3, COL_LEVEL4,
    COL_LEVEL5, COL_ID, COL_END_ID, COL_D2_ID, COL_D3_ID, COL_D4_ID, COL_D5_ID
};

// Lookup file column positions.
enum LookupColumn { LK_ID = 0, LK_PARENT = 1 };

[[noreturn]] void fail( const std::string& aMessage ) {
    throw std::runtime_error( aMessage );
}

void check( const arrow::Status& aStatus, const char* aWhat ) {
    if( !aStatus.ok() ) {
        fail( std::string( aWhat ) + ": " + aStatus.ToString() );
    }
}

template<class T>
T unwrap( arrow::Result<T> aResult, const char* aWhat ) {
    if( !aResult.ok() ) {
        fail( std::string( aWhat ) + ": " + aResult.status().ToString() );
    }
    return std::move( aResult ).ValueOrDie();
}

std::string pathUtf8( const fs::path& aPath ) {
#if defined( __cpp_char8_t )
    const std::u8string s = aPath.u8string();
    return std::string( s.begin(), s.end() );
#else
    return aPath.u8string();
#endif
}

fs::path utf8Path( const std::string& aText ) {
#if defined( __cpp_char8_t )
    return fs::path( std::u8string( aText.begin(), aText.end() ) );
#else
    return fs::u8path( aText );
#endif
}

std::string formatSeconds( double aSeconds ) {
    char buffer[ 64 ];
    if( aSeconds > 100.0 * 60.0 ) {
        std::snprintf( buffer, sizeof( buffer ), "%.1f h", aSeconds / 3600.0 );
    }
    else if( aSeconds > 100.0 ) {
        std::snprintf( buffer, sizeof( buffer ), "%.1f min", aSeconds / 60.0 );
    }
    else {
        std::snprintf( buffer, sizeof( buffer ), "%.1f s", aSeconds );
    }
    return buffer;
}

std::string utcNow() {
    const auto now = std::chrono::system_clock::now();
    const long long micros = std::chrono::duration_cast<std::chrono::microseconds>(
        now.time_since_epoch() ).count();
    const std::time_t seconds = static_cast<std::time_t>( micros / 1000000 );
    std::tm parts;
#if defined( _WIN32 )
    gmtime_s( &parts, &seconds );
#else
    gmtime_r( &seconds, &parts );
#endif
    char buffer[ 64 ];
    std::snprintf( buffer, sizeof( buffer ), "%04d-%02d-%02dT%02d:%02d:%02d.%06d+00:00",
                   parts.tm_year + 1900, parts.tm_mon + 1, parts.tm_mday, parts.tm_hour,
                   parts.tm_min, parts.tm_sec, static_cast<int>( micros % 1000000 ) );
    return buffer;
}

std::string randomHex8() {
    std::random_device device;
    std::mt19937 generator( device() ^ static_cast<unsigned int>(
        std::chrono::steady_clock::now().time_since_epoch().count() ) );
    char buffer[ 16 ];
    std::snprintf( buffer, sizeof( buffer ), "%08x", static_cast<unsigned int>( generator() ) );
    return buffer;
}

// ---------------------------------------------------------------------------
// SHA-256 (folder names, document ids and file hashes, as the converter).
// ---------------------------------------------------------------------------

const uint32_t SHA256_K[ 64 ] = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
};

class Sha256 {
public:
    Sha256(): mBits( 0 ), mUsed( 0 ) {
        const uint32_t initial[ 8 ] = { 0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
                                        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19 };
        std::memcpy( mState, initial, sizeof( mState ) );
    }

    void update( const void* aData, size_t aLength ) {
        const uint8_t* data = static_cast<const uint8_t*>( aData );
        mBits += static_cast<uint64_t>( aLength ) * 8;
        while( aLength > 0 ) {
            const size_t take = std::min( aLength, size_t( 64 ) - mUsed );
            std::memcpy( mBuffer + mUsed, data, take );
            mUsed += take;
            data += take;
            aLength -= take;
            if( mUsed == 64 ) {
                transform( mBuffer );
                mUsed = 0;
            }
        }
    }

    std::string hexDigest() {
        const uint64_t bits = mBits;
        mBuffer[ mUsed++ ] = 0x80;
        if( mUsed > 56 ) {
            while( mUsed < 64 ) {
                mBuffer[ mUsed++ ] = 0;
            }
            transform( mBuffer );
            mUsed = 0;
        }
        while( mUsed < 56 ) {
            mBuffer[ mUsed++ ] = 0;
        }
        for( int i = 7; i >= 0; --i ) {
            mBuffer[ mUsed++ ] = static_cast<uint8_t>( bits >> ( i * 8 ) );
        }
        transform( mBuffer );
        char hex[ 65 ];
        for( int i = 0; i < 8; ++i ) {
            std::snprintf( hex + i * 8, 9, "%08x", mState[ i ] );
        }
        return std::string( hex, 64 );
    }

private:
    static uint32_t rotr( uint32_t aValue, int aBits ) {
        return ( aValue >> aBits ) | ( aValue << ( 32 - aBits ) );
    }

    void transform( const uint8_t* aBlock ) {
        uint32_t w[ 64 ];
        for( int i = 0; i < 16; ++i ) {
            w[ i ] = ( uint32_t( aBlock[ 4 * i ] ) << 24 ) | ( uint32_t( aBlock[ 4 * i + 1 ] ) << 16 )
                   | ( uint32_t( aBlock[ 4 * i + 2 ] ) << 8 ) | uint32_t( aBlock[ 4 * i + 3 ] );
        }
        for( int i = 16; i < 64; ++i ) {
            const uint32_t s0 = rotr( w[ i - 15 ], 7 ) ^ rotr( w[ i - 15 ], 18 ) ^ ( w[ i - 15 ] >> 3 );
            const uint32_t s1 = rotr( w[ i - 2 ], 17 ) ^ rotr( w[ i - 2 ], 19 ) ^ ( w[ i - 2 ] >> 10 );
            w[ i ] = w[ i - 16 ] + s0 + w[ i - 7 ] + s1;
        }
        uint32_t a = mState[ 0 ], b = mState[ 1 ], c = mState[ 2 ], d = mState[ 3 ];
        uint32_t e = mState[ 4 ], f = mState[ 5 ], g = mState[ 6 ], h = mState[ 7 ];
        for( int i = 0; i < 64; ++i ) {
            const uint32_t s1 = rotr( e, 6 ) ^ rotr( e, 11 ) ^ rotr( e, 25 );
            const uint32_t choice = ( e & f ) ^ ( ~e & g );
            const uint32_t t1 = h + s1 + choice + SHA256_K[ i ] + w[ i ];
            const uint32_t s0 = rotr( a, 2 ) ^ rotr( a, 13 ) ^ rotr( a, 22 );
            const uint32_t majority = ( a & b ) ^ ( a & c ) ^ ( b & c );
            const uint32_t t2 = s0 + majority;
            h = g; g = f; f = e; e = d + t1; d = c; c = b; b = a; a = t1 + t2;
        }
        mState[ 0 ] += a; mState[ 1 ] += b; mState[ 2 ] += c; mState[ 3 ] += d;
        mState[ 4 ] += e; mState[ 5 ] += f; mState[ 6 ] += g; mState[ 7 ] += h;
    }

    uint32_t mState[ 8 ];
    uint64_t mBits;
    uint8_t mBuffer[ 64 ];
    size_t mUsed;
};

std::string sha256Text( std::string_view aText ) {
    Sha256 hash;
    hash.update( aText.data(), aText.size() );
    return hash.hexDigest();
}

std::string sha256File( const fs::path& aPath ) {
    std::ifstream in( aPath, std::ios::binary );
    if( !in ) {
        fail( "cannot read " + pathUtf8( aPath ) );
    }
    std::vector<char> buffer( size_t( 1 ) << 20 );
    Sha256 hash;
    while( in ) {
        in.read( buffer.data(), static_cast<std::streamsize>( buffer.size() ) );
        const std::streamsize count = in.gcount();
        if( count > 0 ) {
            hash.update( buffer.data(), static_cast<size_t>( count ) );
        }
    }
    return hash.hexDigest();
}

// ---------------------------------------------------------------------------
// Text rules: XML whitespace, Python float(), repr() and json.dumps().
// ---------------------------------------------------------------------------

inline bool isXmlSpace( char aChar ) {
    return aChar == ' ' || aChar == '\t' || aChar == '\n' || aChar == '\r';
}

bool allXmlSpace( std::string_view aText ) {
    for( char c : aText ) {
        if( !isXmlSpace( c ) ) {
            return false;
        }
    }
    return true;
}

std::string_view trimXmlSpace( std::string_view aText ) {
    size_t begin = 0;
    size_t end = aText.size();
    while( begin < end && isXmlSpace( aText[ begin ] ) ) {
        ++begin;
    }
    while( end > begin && isXmlSpace( aText[ end - 1 ] ) ) {
        --end;
    }
    return aText.substr( begin, end - begin );
}

inline bool isAsciiDigit( char aChar ) {
    return aChar >= '0' && aChar <= '9';
}

// Whitespace that Python's float() strips (ASCII part of str.isspace()).
inline bool isPythonSpace( unsigned char aChar ) {
    return aChar == ' ' || ( aChar >= 0x09 && aChar <= 0x0d ) || ( aChar >= 0x1c && aChar <= 0x1f );
}

bool equalsLower( std::string_view aText, const char* aLower ) {
    const size_t length = std::strlen( aLower );
    if( aText.size() != length ) {
        return false;
    }
    for( size_t i = 0; i < length; ++i ) {
        char c = aText[ i ];
        if( c >= 'A' && c <= 'Z' ) {
            c = static_cast<char>( c - 'A' + 'a' );
        }
        if( c != aLower[ i ] ) {
            return false;
        }
    }
    return true;
}

/*!
 * \brief Parse text as Python's float() does (ASCII forms), correctly rounded.
 * \return False when float() would raise ValueError.
 */
bool parsePythonFloat( std::string_view aText, double& aValue ) {
    size_t begin = 0;
    size_t end = aText.size();
    while( begin < end && isPythonSpace( static_cast<unsigned char>( aText[ begin ] ) ) ) {
        ++begin;
    }
    while( end > begin && isPythonSpace( static_cast<unsigned char>( aText[ end - 1 ] ) ) ) {
        --end;
    }
    if( begin == end ) {
        return false;
    }
    std::string_view text = aText.substr( begin, end - begin );
    bool negative = false;
    size_t position = 0;
    if( text[ 0 ] == '+' || text[ 0 ] == '-' ) {
        negative = text[ 0 ] == '-';
        position = 1;
    }
    const std::string_view body = text.substr( position );
    if( equalsLower( body, "inf" ) || equalsLower( body, "infinity" ) ) {
        aValue = negative ? -std::numeric_limits<double>::infinity() : std::numeric_limits<double>::infinity();
        return true;
    }
    if( equalsLower( body, "nan" ) ) {
        aValue = negative ? -std::numeric_limits<double>::quiet_NaN() : std::numeric_limits<double>::quiet_NaN();
        return true;
    }

    // digitpart: digit (["_"] digit)*
    char clean[ 512 ];
    size_t used = 0;
    if( body.size() + 4 > sizeof( clean ) ) {
        // Longer than any number GCAM writes; let the general path decide.
        std::string copy;
        if( negative ) {
            copy.push_back( '-' );
        }
        for( char c : body ) {
            if( c != '_' ) {
                copy.push_back( c );
            }
        }
        char* stop = nullptr;
        aValue = std::strtod( copy.c_str(), &stop );
        return stop && *stop == '\0' && !copy.empty();
    }
    if( negative ) {
        clean[ used++ ] = '-';
    }
    size_t k = 0;
    const size_t n = body.size();
    auto digits = [ & ]() -> bool {
        if( k >= n || !isAsciiDigit( body[ k ] ) ) {
            return false;
        }
        clean[ used++ ] = body[ k++ ];
        while( k < n ) {
            if( isAsciiDigit( body[ k ] ) ) {
                clean[ used++ ] = body[ k++ ];
            }
            else if( body[ k ] == '_' && k + 1 < n && isAsciiDigit( body[ k + 1 ] ) ) {
                ++k;
            }
            else {
                break;
            }
        }
        return true;
    };
    const bool integerPart = digits();
    bool fractionPart = false;
    if( k < n && body[ k ] == '.' ) {
        if( !integerPart ) {
            clean[ used++ ] = '0';
        }
        clean[ used++ ] = '.';
        ++k;
        fractionPart = digits();
        if( !fractionPart ) {
            clean[ used++ ] = '0';
        }
    }
    if( !integerPart && !fractionPart ) {
        return false;
    }
    if( k < n && ( body[ k ] == 'e' || body[ k ] == 'E' ) ) {
        clean[ used++ ] = 'e';
        ++k;
        if( k < n && ( body[ k ] == '+' || body[ k ] == '-' ) ) {
            if( body[ k ] == '-' ) {
                clean[ used++ ] = '-';
            }
            ++k;
        }
        if( !digits() ) {
            return false;
        }
    }
    if( k != n ) {
        return false;
    }
    // The text now has the form -?d+(.d+)?(e-?d+)?: correctly rounded conversion
    // with Arrow's fast parser; strtod gives Python's inf or 0 out of range.
    if( arrow::internal::StringToFloat( clean, used, '.', &aValue ) ) {
        return true;
    }
    clean[ used ] = '\0';
    char* stop = nullptr;
    aValue = std::strtod( clean, &stop );
    return stop == clean + used;
}

/*!
 * \brief Write Python's repr() of a float into aOut (at least 32 chars).
 * \return The number of characters written.
 */
size_t pythonRepr( double aValue, char* aOut ) {
    if( std::isnan( aValue ) ) {
        std::memcpy( aOut, "nan", 3 );
        return 3;
    }
    if( std::isinf( aValue ) ) {
        if( aValue > 0 ) {
            std::memcpy( aOut, "inf", 3 );
            return 3;
        }
        std::memcpy( aOut, "-inf", 4 );
        return 4;
    }
    char shortest[ 64 ];
    const std::to_chars_result result = std::to_chars( shortest, shortest + sizeof( shortest ), aValue,
                                                       std::chars_format::scientific );
    const char* p = shortest;
    const char* end = result.ptr;
    size_t out = 0;
    if( *p == '-' ) {
        aOut[ out++ ] = '-';
        ++p;
    }
    char digits[ 32 ];
    int count = 0;
    while( p < end && *p != 'e' ) {
        if( *p != '.' ) {
            digits[ count++ ] = *p;
        }
        ++p;
    }
    int exponent = 0;
    if( p < end ) {
        ++p;
        bool negativeExponent = false;
        if( p < end && ( *p == '+' || *p == '-' ) ) {
            negativeExponent = *p == '-';
            ++p;
        }
        while( p < end ) {
            exponent = exponent * 10 + ( *p - '0' );
            ++p;
        }
        if( negativeExponent ) {
            exponent = -exponent;
        }
    }
    while( count > 1 && digits[ count - 1 ] == '0' ) {
        --count;
    }
    if( count == 1 && digits[ 0 ] == '0' ) {
        std::memcpy( aOut + out, "0.0", 3 );
        return out + 3;
    }
    const int point = exponent + 1;
    if( point <= -4 || point > 16 ) {
        aOut[ out++ ] = digits[ 0 ];
        if( count > 1 ) {
            aOut[ out++ ] = '.';
            std::memcpy( aOut + out, digits + 1, size_t( count - 1 ) );
            out += size_t( count - 1 );
        }
        const int e = point - 1;
        aOut[ out++ ] = 'e';
        aOut[ out++ ] = e < 0 ? '-' : '+';
        const int magnitude = e < 0 ? -e : e;
        if( magnitude < 10 ) {
            aOut[ out++ ] = '0';
        }
        out += size_t( std::snprintf( aOut + out, 8, "%d", magnitude ) );
    }
    else if( point <= 0 ) {
        aOut[ out++ ] = '0';
        aOut[ out++ ] = '.';
        for( int i = 0; i < -point; ++i ) {
            aOut[ out++ ] = '0';
        }
        std::memcpy( aOut + out, digits, size_t( count ) );
        out += size_t( count );
    }
    else if( point >= count ) {
        std::memcpy( aOut + out, digits, size_t( count ) );
        out += size_t( count );
        for( int i = count; i < point; ++i ) {
            aOut[ out++ ] = '0';
        }
        aOut[ out++ ] = '.';
        aOut[ out++ ] = '0';
    }
    else {
        std::memcpy( aOut + out, digits, size_t( point ) );
        out += size_t( point );
        aOut[ out++ ] = '.';
        std::memcpy( aOut + out, digits + point, size_t( count - point ) );
        out += size_t( count - point );
    }
    return out;
}

//! The converter's int16 rule: int(text) whose str() gives back the same text.
bool canonicalInt16( std::string_view aText, int16_t& aValue ) {
    if( aText.empty() ) {
        return false;
    }
    size_t i = 0;
    bool negative = false;
    if( aText[ 0 ] == '-' ) {
        negative = true;
        i = 1;
    }
    if( i >= aText.size() ) {
        return false;
    }
    if( aText[ i ] == '0' && ( aText.size() - i > 1 || negative ) ) {
        return false;
    }
    int value = 0;
    for( size_t k = i; k < aText.size(); ++k ) {
        if( !isAsciiDigit( aText[ k ] ) ) {
            return false;
        }
        value = value * 10 + ( aText[ k ] - '0' );
        if( value > 32768 ) {
            return false;
        }
    }
    if( negative ) {
        value = -value;
    }
    if( value < -32768 || value > 32767 ) {
        return false;
    }
    aValue = static_cast<int16_t>( value );
    return true;
}

//! A JSON string as Python's json.dumps(..., ensure_ascii=False) writes it.
void appendPythonJsonString( std::string& aOut, std::string_view aText ) {
    aOut.push_back( '"' );
    for( char ch : aText ) {
        const unsigned char c = static_cast<unsigned char>( ch );
        switch( c ) {
        case '"': aOut += "\\\""; break;
        case '\\': aOut += "\\\\"; break;
        case '\n': aOut += "\\n"; break;
        case '\r': aOut += "\\r"; break;
        case '\t': aOut += "\\t"; break;
        case '\b': aOut += "\\b"; break;
        case '\f': aOut += "\\f"; break;
        default:
            if( c < 0x20 ) {
                char escape[ 8 ];
                std::snprintf( escape, sizeof( escape ), "\\u%04x", c );
                aOut += escape;
            }
            else {
                aOut.push_back( ch );
            }
        }
    }
    aOut.push_back( '"' );
}

void appendUtf8( std::string& aOut, uint32_t aCode ) {
    if( aCode < 0x80 ) {
        aOut.push_back( static_cast<char>( aCode ) );
    }
    else if( aCode < 0x800 ) {
        aOut.push_back( static_cast<char>( 0xc0 | ( aCode >> 6 ) ) );
        aOut.push_back( static_cast<char>( 0x80 | ( aCode & 0x3f ) ) );
    }
    else if( aCode < 0x10000 ) {
        aOut.push_back( static_cast<char>( 0xe0 | ( aCode >> 12 ) ) );
        aOut.push_back( static_cast<char>( 0x80 | ( ( aCode >> 6 ) & 0x3f ) ) );
        aOut.push_back( static_cast<char>( 0x80 | ( aCode & 0x3f ) ) );
    }
    else {
        aOut.push_back( static_cast<char>( 0xf0 | ( aCode >> 18 ) ) );
        aOut.push_back( static_cast<char>( 0x80 | ( ( aCode >> 12 ) & 0x3f ) ) );
        aOut.push_back( static_cast<char>( 0x80 | ( ( aCode >> 6 ) & 0x3f ) ) );
        aOut.push_back( static_cast<char>( 0x80 | ( aCode & 0x3f ) ) );
    }
}

/*!
 * \brief The converter's folder name: re.sub(r"[^\w. -]", "_", name).strip(". ")[:72].
 * \details Bytes of non-ASCII characters are kept (Python keeps letters).
 */
std::string safeFolderName( const std::string& aName ) {
    std::string safe;
    for( char ch : aName ) {
        const unsigned char c = static_cast<unsigned char>( ch );
        const bool keep = ( c >= 'a' && c <= 'z' ) || ( c >= 'A' && c <= 'Z' ) || isAsciiDigit( ch )
                          || ch == '_' || ch == '.' || ch == ' ' || ch == '-' || c >= 0x80;
        safe.push_back( keep ? ch : '_' );
    }
    size_t begin = 0;
    size_t end = safe.size();
    while( begin < end && ( safe[ begin ] == '.' || safe[ begin ] == ' ' ) ) {
        ++begin;
    }
    while( end > begin && ( safe[ end - 1 ] == '.' || safe[ end - 1 ] == ' ' ) ) {
        --end;
    }
    safe = safe.substr( begin, end - begin );
    // Keep at most 72 code points.
    size_t points = 0;
    for( size_t i = 0; i < safe.size(); ++i ) {
        if( ( static_cast<unsigned char>( safe[ i ] ) & 0xc0 ) != 0x80 ) {
            if( points == 72 ) {
                safe.resize( i );
                break;
            }
            ++points;
        }
    }
    return safe.empty() ? std::string( "scenario" ) : safe;
}

// ---------------------------------------------------------------------------
// A small JSON document model for dataset.json and collection.json, written in
// the layout of Python's json.dumps(indent=2, ensure_ascii=False).
// ---------------------------------------------------------------------------

struct JsonValue {
    enum Kind { NUL, BOOLEAN, NUMBER, STRING, ARRAY, OBJECT };
    Kind kind = NUL;
    bool flag = false;
    std::string text;
    std::vector<JsonValue> items;
    std::vector<std::pair<std::string, JsonValue> > fields;

    JsonValue& set( const std::string& aKey, JsonValue aValue ) {
        for( auto& field : fields ) {
            if( field.first == aKey ) {
                field.second = std::move( aValue );
                return field.second;
            }
        }
        fields.emplace_back( aKey, std::move( aValue ) );
        return fields.back().second;
    }

    JsonValue* find( const std::string& aKey ) {
        for( auto& field : fields ) {
            if( field.first == aKey ) {
                return &field.second;
            }
        }
        return nullptr;
    }
};

JsonValue jsonString( std::string_view aText ) {
    JsonValue value;
    value.kind = JsonValue::STRING;
    value.text = std::string( aText );
    return value;
}

JsonValue jsonNumber( long long aNumber ) {
    JsonValue value;
    value.kind = JsonValue::NUMBER;
    value.text = std::to_string( aNumber );
    return value;
}

JsonValue jsonBool( bool aFlag ) {
    JsonValue value;
    value.kind = JsonValue::BOOLEAN;
    value.flag = aFlag;
    return value;
}

JsonValue jsonArray() {
    JsonValue value;
    value.kind = JsonValue::ARRAY;
    return value;
}

JsonValue jsonObject() {
    JsonValue value;
    value.kind = JsonValue::OBJECT;
    return value;
}

class JsonReader {
public:
    explicit JsonReader( std::string_view aText ): mText( aText ), mPos( 0 ) {}

    JsonValue document() {
        JsonValue value = parseValue();
        skipSpace();
        if( mPos != mText.size() ) {
            fail( "unexpected text after the JSON value" );
        }
        return value;
    }

private:
    void skipSpace() {
        while( mPos < mText.size() && ( mText[ mPos ] == ' ' || mText[ mPos ] == '\t'
                                        || mText[ mPos ] == '\n' || mText[ mPos ] == '\r' ) ) {
            ++mPos;
        }
    }

    bool consume( const char* aWord ) {
        const size_t length = std::strlen( aWord );
        if( mText.compare( mPos, length, aWord ) == 0 ) {
            mPos += length;
            return true;
        }
        return false;
    }

    uint32_t hex4() {
        if( mPos + 4 > mText.size() ) {
            fail( "short \\u escape in JSON" );
        }
        uint32_t code = 0;
        for( int i = 0; i < 4; ++i ) {
            const char c = mText[ mPos++ ];
            code <<= 4;
            if( c >= '0' && c <= '9' ) code |= uint32_t( c - '0' );
            else if( c >= 'a' && c <= 'f' ) code |= uint32_t( c - 'a' + 10 );
            else if( c >= 'A' && c <= 'F' ) code |= uint32_t( c - 'A' + 10 );
            else fail( "bad \\u escape in JSON" );
        }
        return code;
    }

    std::string parseString() {
        if( mPos >= mText.size() || mText[ mPos ] != '"' ) {
            fail( "expected a JSON string" );
        }
        ++mPos;
        std::string out;
        while( true ) {
            if( mPos >= mText.size() ) {
                fail( "unterminated JSON string" );
            }
            const char c = mText[ mPos++ ];
            if( c == '"' ) {
                break;
            }
            if( c != '\\' ) {
                out.push_back( c );
                continue;
            }
            if( mPos >= mText.size() ) {
                fail( "unterminated JSON escape" );
            }
            const char e = mText[ mPos++ ];
            switch( e ) {
            case '"': out.push_back( '"' ); break;
            case '\\': out.push_back( '\\' ); break;
            case '/': out.push_back( '/' ); break;
            case 'b': out.push_back( '\b' ); break;
            case 'f': out.push_back( '\f' ); break;
            case 'n': out.push_back( '\n' ); break;
            case 'r': out.push_back( '\r' ); break;
            case 't': out.push_back( '\t' ); break;
            case 'u': {
                uint32_t code = hex4();
                if( code >= 0xd800 && code < 0xdc00 && consume( "\\u" ) ) {
                    const uint32_t low = hex4();
                    code = 0x10000 + ( ( code - 0xd800 ) << 10 ) + ( low - 0xdc00 );
                }
                appendUtf8( out, code );
                break;
            }
            default:
                fail( "bad JSON escape" );
            }
        }
        return out;
    }

    JsonValue parseValue() {
        skipSpace();
        if( mPos >= mText.size() ) {
            fail( "unexpected end of JSON" );
        }
        const char c = mText[ mPos ];
        if( c == '{' ) {
            ++mPos;
            JsonValue object = jsonObject();
            skipSpace();
            if( mPos < mText.size() && mText[ mPos ] == '}' ) {
                ++mPos;
                return object;
            }
            while( true ) {
                skipSpace();
                std::string key = parseString();
                skipSpace();
                if( mPos >= mText.size() || mText[ mPos ] != ':' ) {
                    fail( "expected ':' in JSON object" );
                }
                ++mPos;
                object.fields.emplace_back( std::move( key ), parseValue() );
                skipSpace();
                if( mPos < mText.size() && mText[ mPos ] == ',' ) {
                    ++mPos;
                    continue;
                }
                if( mPos < mText.size() && mText[ mPos ] == '}' ) {
                    ++mPos;
                    return object;
                }
                fail( "expected ',' or '}' in JSON object" );
            }
        }
        if( c == '[' ) {
            ++mPos;
            JsonValue array = jsonArray();
            skipSpace();
            if( mPos < mText.size() && mText[ mPos ] == ']' ) {
                ++mPos;
                return array;
            }
            while( true ) {
                array.items.push_back( parseValue() );
                skipSpace();
                if( mPos < mText.size() && mText[ mPos ] == ',' ) {
                    ++mPos;
                    continue;
                }
                if( mPos < mText.size() && mText[ mPos ] == ']' ) {
                    ++mPos;
                    return array;
                }
                fail( "expected ',' or ']' in JSON array" );
            }
        }
        if( c == '"' ) {
            return jsonString( parseString() );
        }
        if( consume( "true" ) ) {
            return jsonBool( true );
        }
        if( consume( "false" ) ) {
            return jsonBool( false );
        }
        if( consume( "null" ) ) {
            return JsonValue();
        }
        const size_t start = mPos;
        while( mPos < mText.size() && ( isAsciiDigit( mText[ mPos ] ) || mText[ mPos ] == '-'
                                        || mText[ mPos ] == '+' || mText[ mPos ] == '.'
                                        || mText[ mPos ] == 'e' || mText[ mPos ] == 'E' ) ) {
            ++mPos;
        }
        if( start == mPos ) {
            fail( "unexpected character in JSON" );
        }
        JsonValue number;
        number.kind = JsonValue::NUMBER;
        number.text = std::string( mText.substr( start, mPos - start ) );
        return number;
    }

    std::string_view mText;
    size_t mPos;
};

void writeJsonValue( std::string& aOut, const JsonValue& aValue, int aLevel ) {
    const auto indent = [ &aOut ]( int aDepth ) {
        aOut.append( size_t( aDepth ) * 2, ' ' );
    };
    switch( aValue.kind ) {
    case JsonValue::NUL: aOut += "null"; break;
    case JsonValue::BOOLEAN: aOut += aValue.flag ? "true" : "false"; break;
    case JsonValue::NUMBER: aOut += aValue.text; break;
    case JsonValue::STRING: appendPythonJsonString( aOut, aValue.text ); break;
    case JsonValue::ARRAY:
        if( aValue.items.empty() ) {
            aOut += "[]";
            break;
        }
        aOut += "[\n";
        for( size_t i = 0; i < aValue.items.size(); ++i ) {
            indent( aLevel + 1 );
            writeJsonValue( aOut, aValue.items[ i ], aLevel + 1 );
            aOut += i + 1 < aValue.items.size() ? ",\n" : "\n";
        }
        indent( aLevel );
        aOut += "]";
        break;
    case JsonValue::OBJECT:
        if( aValue.fields.empty() ) {
            aOut += "{}";
            break;
        }
        aOut += "{\n";
        for( size_t i = 0; i < aValue.fields.size(); ++i ) {
            indent( aLevel + 1 );
            appendPythonJsonString( aOut, aValue.fields[ i ].first );
            aOut += ": ";
            writeJsonValue( aOut, aValue.fields[ i ].second, aLevel + 1 );
            aOut += i + 1 < aValue.fields.size() ? ",\n" : "\n";
        }
        indent( aLevel );
        aOut += "}";
        break;
    }
}

void writeJsonFile( const fs::path& aPath, const JsonValue& aValue ) {
    std::string text;
    writeJsonValue( text, aValue, 0 );
    std::ofstream out( aPath, std::ios::binary | std::ios::trunc );
    out.write( text.data(), static_cast<std::streamsize>( text.size() ) );
    out.close();
    if( !out ) {
        fail( "cannot write " + pathUtf8( aPath ) );
    }
}

JsonValue readJsonFile( const fs::path& aPath ) {
    std::ifstream in( aPath, std::ios::binary );
    if( !in ) {
        fail( "cannot read " + pathUtf8( aPath ) );
    }
    std::string text( ( std::istreambuf_iterator<char>( in ) ), std::istreambuf_iterator<char>() );
    if( text.size() >= 3 && text.compare( 0, 3, "\xEF\xBB\xBF" ) == 0 ) {
        text.erase( 0, 3 );
    }
    return JsonReader( text ).document();
}

// ---------------------------------------------------------------------------
// Streaming XML tokenizer for the XML that GCAM writes (and BaseX accepts).
// ---------------------------------------------------------------------------

typedef std::vector<std::pair<std::string, std::string> > Attributes;

class XmlTokenizer {
public:
    XmlTokenizer(): mPos( 0 ), mComments( 0 ), mInstructions( 0 ), mUnknownEntities( 0 ) {}

    /*!
     * \brief Add data and report every complete construct to the handler.
     * \details Handler needs start( name, attributes, count ), characters( text ) and
     *          end( name ). Incomplete markup at the end of the data waits for more.
     */
    template<class Handler>
    void feed( const char* aData, size_t aLength, bool aFinal, Handler& aHandler ) {
        if( aLength > 0 ) {
            mBuffer.append( aData, aLength );
        }
        while( mPos < mBuffer.size() ) {
            if( mBuffer[ mPos ] != '<' ) {
                const size_t lt = mBuffer.find( '<', mPos );
                size_t stop = lt == std::string::npos ? mBuffer.size() : lt;
                if( lt == std::string::npos && !aFinal ) {
                    // Keep an unfinished entity or a CR that may start CR LF.
                    const size_t amp = mBuffer.find_last_of( '&', stop - 1 );
                    if( amp != std::string::npos && amp >= mPos
                        && mBuffer.find( ';', amp ) == std::string::npos ) {
                        stop = amp;
                    }
                    if( stop > mPos && mBuffer[ stop - 1 ] == '\r' ) {
                        --stop;
                    }
                    if( stop == mPos ) {
                        break;
                    }
                }
                decode( mBuffer.data() + mPos, mBuffer.data() + stop, false, mText );
                aHandler.characters( std::string_view( mText ) );
                mPos = stop;
                continue;
            }
            const size_t available = mBuffer.size() - mPos;
            if( available < 2 ) {
                break;
            }
            const char next = mBuffer[ mPos + 1 ];
            if( next == '?' ) {
                const size_t close = mBuffer.find( "?>", mPos + 2 );
                if( close == std::string::npos ) {
                    break;
                }
                ++mInstructions;
                mPos = close + 2;
                continue;
            }
            if( next == '!' ) {
                if( mBuffer.compare( mPos, 4, "<!--" ) == 0 ) {
                    const size_t close = mBuffer.find( "-->", mPos + 4 );
                    if( close == std::string::npos ) {
                        break;
                    }
                    ++mComments;
                    mPos = close + 3;
                    continue;
                }
                if( mBuffer.compare( mPos, 9, "<![CDATA[" ) == 0 ) {
                    const size_t close = mBuffer.find( "]]>", mPos + 9 );
                    if( close == std::string::npos ) {
                        break;
                    }
                    mText.clear();
                    for( size_t i = mPos + 9; i < close; ++i ) {
                        if( mBuffer[ i ] == '\r' ) {
                            mText.push_back( '\n' );
                            if( i + 1 < close && mBuffer[ i + 1 ] == '\n' ) {
                                ++i;
                            }
                        }
                        else {
                            mText.push_back( mBuffer[ i ] );
                        }
                    }
                    aHandler.characters( std::string_view( mText ) );
                    mPos = close + 3;
                    continue;
                }
                if( available < 9 && !aFinal ) {
                    break;
                }
                const size_t close = mBuffer.find( '>', mPos + 2 );
                if( close == std::string::npos ) {
                    break;
                }
                ++mInstructions;
                mPos = close + 1;
                continue;
            }
            if( next == '/' ) {
                const size_t close = mBuffer.find( '>', mPos + 2 );
                if( close == std::string::npos ) {
                    break;
                }
                std::string_view name( mBuffer.data() + mPos + 2, close - mPos - 2 );
                name = trimXmlSpace( name );
                aHandler.end( name );
                mPos = close + 1;
                continue;
            }
            // Start tag: find '>' outside quoted attribute values.
            size_t i = mPos + 1;
            char quote = 0;
            for( ; i < mBuffer.size(); ++i ) {
                const char c = mBuffer[ i ];
                if( quote ) {
                    if( c == quote ) {
                        quote = 0;
                    }
                }
                else if( c == '"' || c == '\'' ) {
                    quote = c;
                }
                else if( c == '>' ) {
                    break;
                }
            }
            if( i == mBuffer.size() ) {
                break;
            }
            startTag( mPos + 1, i, aHandler );
            mPos = i + 1;
        }
        if( aFinal && mPos < mBuffer.size() ) {
            fail( "the XML ends inside markup" );
        }
        if( mPos > 0 ) {
            mBuffer.erase( 0, mPos );
            mPos = 0;
        }
    }

    size_t comments() const { return mComments; }
    size_t unknownEntities() const { return mUnknownEntities; }

private:
    template<class Handler>
    void startTag( size_t aBegin, size_t aClose, Handler& aHandler ) {
        const char* s = mBuffer.data();
        size_t end = aClose;
        bool empty = false;
        if( end > aBegin && s[ end - 1 ] == '/' ) {
            empty = true;
            --end;
        }
        size_t i = aBegin;
        while( i < end && !isXmlSpace( s[ i ] ) ) {
            ++i;
        }
        const std::string_view name( s + aBegin, i - aBegin );
        if( name.empty() ) {
            fail( "an element without a name" );
        }
        size_t count = 0;
        while( true ) {
            while( i < end && isXmlSpace( s[ i ] ) ) {
                ++i;
            }
            if( i >= end ) {
                break;
            }
            size_t k = i;
            while( k < end && s[ k ] != '=' && !isXmlSpace( s[ k ] ) ) {
                ++k;
            }
            const std::string_view key( s + i, k - i );
            while( k < end && isXmlSpace( s[ k ] ) ) {
                ++k;
            }
            if( k >= end || s[ k ] != '=' ) {
                fail( "an attribute without a value in <" + std::string( name ) + ">" );
            }
            ++k;
            while( k < end && isXmlSpace( s[ k ] ) ) {
                ++k;
            }
            if( k >= end || ( s[ k ] != '"' && s[ k ] != '\'' ) ) {
                fail( "an unquoted attribute value in <" + std::string( name ) + ">" );
            }
            const char quote = s[ k++ ];
            const char* valueEnd = static_cast<const char*>( std::memchr( s + k, quote, end - k ) );
            if( !valueEnd ) {
                fail( "an unterminated attribute value in <" + std::string( name ) + ">" );
            }
            if( mAttributes.size() <= count ) {
                mAttributes.emplace_back();
            }
            mAttributes[ count ].first.assign( key.data(), key.size() );
            decode( s + k, valueEnd, true, mAttributes[ count ].second );
            ++count;
            i = size_t( valueEnd - s ) + 1;
        }
        aHandler.start( name, mAttributes, count );
        if( empty ) {
            aHandler.end( name );
        }
    }

    /*!
     * \brief Replace entity and character references, normalize line ends and, in
     *        attribute values, turn literal tab and newline into spaces (XML 1.0).
     */
    void decode( const char* aBegin, const char* aEnd, bool aAttribute, std::string& aOut ) {
        aOut.clear();
        const char* p = aBegin;
        while( p < aEnd ) {
            const char* q = p;
            while( q < aEnd && *q != '&' && *q != '\r' && !( aAttribute && ( *q == '\n' || *q == '\t' ) ) ) {
                ++q;
            }
            aOut.append( p, q );
            if( q == aEnd ) {
                break;
            }
            p = q;
            if( *p == '&' ) {
                const size_t window = std::min<size_t>( size_t( aEnd - p ), 16 );
                const char* semi = static_cast<const char*>( std::memchr( p, ';', window ) );
                if( !semi ) {
                    aOut.push_back( '&' );
                    ++p;
                    ++mUnknownEntities;
                    continue;
                }
                const std::string_view entity( p + 1, size_t( semi - p - 1 ) );
                bool known = true;
                if( entity == "lt" ) aOut.push_back( '<' );
                else if( entity == "gt" ) aOut.push_back( '>' );
                else if( entity == "amp" ) aOut.push_back( '&' );
                else if( entity == "quot" ) aOut.push_back( '"' );
                else if( entity == "apos" ) aOut.push_back( '\'' );
                else if( entity.size() > 1 && entity[ 0 ] == '#' ) {
                    uint32_t code = 0;
                    const bool hex = entity[ 1 ] == 'x';
                    const std::string_view digitsText = entity.substr( hex ? 2 : 1 );
                    const std::from_chars_result parsed = std::from_chars(
                        digitsText.data(), digitsText.data() + digitsText.size(), code, hex ? 16 : 10 );
                    known = !digitsText.empty() && parsed.ec == std::errc()
                            && parsed.ptr == digitsText.data() + digitsText.size() && code <= 0x10ffff;
                    if( known ) {
                        appendUtf8( aOut, code );
                    }
                }
                else {
                    known = false;
                }
                if( !known ) {
                    aOut.append( p, semi + 1 );
                    ++mUnknownEntities;
                }
                p = semi + 1;
            }
            else if( *p == '\r' ) {
                aOut.push_back( aAttribute ? ' ' : '\n' );
                ++p;
                if( p < aEnd && *p == '\n' ) {
                    ++p;
                }
            }
            else {
                aOut.push_back( ' ' );
                ++p;
            }
        }
    }

    std::string mBuffer;
    size_t mPos;
    std::string mText;
    Attributes mAttributes;
    size_t mComments;
    size_t mInstructions;
    size_t mUnknownEntities;
};

// ---------------------------------------------------------------------------
// Rows.
// ---------------------------------------------------------------------------

//! A string in a segment's arena; a negative length means null.
struct StrRef {
    uint32_t offset;
    int32_t length;
};

const StrRef NULL_STR = { 0, -1 };

enum RowFlag : uint8_t {
    HAS_YEAR = 1, HAS_VINTAGE = 2, HAS_VALUE = 4, HAS_END = 8, IS_CONTAINER = 16
};

struct NodeRow {
    int32_t id = 0;
    int32_t parent = -1;
    int32_t endId = 0;
    int32_t ancestor[ 4 ] = { -1, -1, -1, -1 };
    double value = 0.0;
    uint32_t tag = 0;
    uint32_t region = 0;          // 0 = null, otherwise 1 + index in the region table
    int16_t depth = 0;
    int16_t year = 0;
    int16_t vintage = 0;
    uint8_t flags = 0;
    StrRef name = NULL_STR;
    StrRef type = NULL_STR;
    StrRef unit = NULL_STR;
    StrRef otherAttrs = NULL_STR;
    StrRef attrOrder = NULL_STR;
    StrRef text = NULL_STR;
    StrRef level[ 3 ] = { NULL_STR, NULL_STR, NULL_STR };
};

//! Interned names with stable storage.
class NameTable {
public:
    uint32_t intern( std::string_view aName ) {
        const auto found = mIndex.find( aName );
        if( found != mIndex.end() ) {
            return found->second;
        }
        mNames.emplace_back( aName );
        const uint32_t index = static_cast<uint32_t>( mNames.size() - 1 );
        mIndex.emplace( std::string_view( mNames.back() ), index );
        return index;
    }

    const std::string& name( uint32_t aIndex ) const { return mNames[ aIndex ]; }
    size_t size() const { return mNames.size(); }

private:
    std::deque<std::string> mNames;
    std::unordered_map<std::string_view, uint32_t> mIndex;
};

//! An element that has started and not yet ended.
struct OpenElement {
    NodeRow row;
    std::string text;
    std::string name;
    bool hasName = false;
    bool hasChild = false;
    int segment = -1;                // segment of the emitted row; -2 for a prefix element
    size_t rowIndex = 0;
    uint32_t regionCode = 0;         // for the element at depth 2
    StrRef nameRef = NULL_STR;
    int nameSegment = -1;
};

struct EndPatch {
    int segment;
    uint32_t tag;
    uint32_t region;
    int32_t id;
    int32_t endId;
};

/*!
 * \brief Builds node rows from XML events.
 * \details aChop selects the BaseX CHOP rule (document text: trim and drop
 *          whitespace-only text). Without it only whitespace-only text is dropped,
 *          which is what an XQuery element constructor does (used for appendData).
 */
class NodeBuilder {
public:
    NodeBuilder( NameTable& aTags, NameTable& aRegions, bool aChop, bool aFilter, int32_t aFirstId )
    : mTags( aTags ), mRegions( aRegions ), mChop( aChop ), mFilter( aFilter ), mNextId( aFirstId ),
      mYearSeen( 65536, false )
    {
        mRegionTag = mTags.intern( "region" );
        mWorldTag = mTags.intern( "world" );
        mScenarioTag = mTags.intern( "scenario" );
        mModelVersionTag = mTags.intern( "model-version" );
        mModelYearTag = mTags.intern( "model-year" );
    }

    //! Place an already written ancestor on the stack (for appended data).
    void pushPrefix( uint32_t aTag, int32_t aId, const std::string& aName, bool aHasName ) {
        if( mOpen.size() <= mDepth ) {
            mOpen.emplace_back();
        }
        OpenElement& element = mOpen[ mDepth ];
        element = OpenElement();
        element.row.id = aId;
        element.row.tag = aTag;
        element.row.depth = static_cast<int16_t>( mDepth );
        element.name = aName;
        element.hasName = aHasName;
        element.hasChild = true;
        element.segment = -2;
        ++mDepth;
        mRootSeen = true;
    }

    void start( std::string_view aTag, const Attributes& aAttributes, size_t aCount ) {
        // Elements removed by the output filter never get an id: the rows are
        // those of the filtered document that BaseX stores.
        if( mSkipDepth > 0 ) {
            ++mSkipDepth;
            return;
        }
        if( mFilter && filtered( aTag, aAttributes, aCount ) ) {
            mSkipDepth = 1;
            ++mFilteredElements;
            return;
        }
        if( mDepth > 0 ) {
            OpenElement& top = mOpen[ mDepth - 1 ];
            if( !top.hasChild ) {
                top.hasChild = true;
                emit( top, true );
            }
            else {
                noteTail( top );
            }
            top.text.clear();
        }
        else if( mRootSeen ) {
            fail( "the XML has more than one root element" );
        }
        if( mNextId >= MAX_ID ) {
            fail( "too many elements for 32-bit ids" );
        }
        const size_t depth = mDepth;
        if( mOpen.size() <= depth ) {
            mOpen.emplace_back();
        }
        OpenElement& element = mOpen[ depth ];
        element.text.clear();
        element.name.clear();
        element.hasName = false;
        element.hasChild = false;
        element.segment = -1;
        element.regionCode = 0;
        element.nameSegment = -1;
        NodeRow& row = element.row;
        row = NodeRow();
        row.id = mNextId++;
        row.depth = static_cast<int16_t>( depth );
        row.parent = depth > 0 ? mOpen[ depth - 1 ].row.id : -1;
        row.tag = mTags.intern( aTag );

        // Attributes: name, type and unit are columns; year and vintage are int16
        // columns when canonical; everything else, in document order, goes to
        // other_attrs, followed by a non-canonical year and vintage.
        mOrder.clear();
        mOther.clear();
        size_t yearIndex = aCount;
        size_t vintageIndex = aCount;
        bool typeIsRegion = false;
        for( size_t i = 0; i < aCount; ++i ) {
            const std::string& key = aAttributes[ i ].first;
            const std::string& value = aAttributes[ i ].second;
            if( i > 0 ) {
                mOrder.push_back( ',' );
            }
            mOrder += key;
            if( key == "name" ) {
                row.name = store( value );
                element.name = value;
                element.hasName = true;
            }
            else if( key == "type" ) {
                row.type = store( value );
                typeIsRegion = value == "region";
            }
            else if( key == "unit" ) {
                row.unit = store( value );
            }
            else if( key == "year" ) {
                yearIndex = i;
            }
            else if( key == "vintage" ) {
                vintageIndex = i;
            }
            else {
                mOther.push_back( i );
            }
        }
        if( yearIndex < aCount ) {
            if( canonicalInt16( aAttributes[ yearIndex ].second, row.year ) ) {
                row.flags |= HAS_YEAR;
            }
            else {
                mOther.push_back( yearIndex );
            }
        }
        if( vintageIndex < aCount ) {
            if( canonicalInt16( aAttributes[ vintageIndex ].second, row.vintage ) ) {
                row.flags |= HAS_VINTAGE;
            }
            else {
                mOther.push_back( vintageIndex );
            }
        }
        if( !mOther.empty() ) {
            mJson.clear();
            mJson.push_back( '{' );
            for( size_t i = 0; i < mOther.size(); ++i ) {
                if( i > 0 ) {
                    mJson += ", ";
                }
                appendPythonJsonString( mJson, aAttributes[ mOther[ i ] ].first );
                mJson += ": ";
                appendPythonJsonString( mJson, aAttributes[ mOther[ i ] ].second );
            }
            mJson.push_back( '}' );
            row.otherAttrs = store( mJson );
        }
        if( aCount > 0 ) {
            row.attrOrder = store( mOrder );
        }

        element.nameRef = row.name;
        element.nameSegment = mSegment;
        if( depth == 2 ) {
            element.regionCode = ( row.tag == mRegionTag && element.hasName )
                                 ? 1 + mRegions.intern( element.name ) : 0;
            row.region = element.regionCode;
        }
        else if( depth > 2 ) {
            row.region = mOpen[ 2 ].regionCode;
        }
        for( size_t d = 2; d <= 5; ++d ) {
            row.ancestor[ d - 2 ] = depth > d ? mOpen[ d ].row.id : -1;
        }
        for( size_t d = 3; d <= 5; ++d ) {
            row.level[ d - 3 ] = depth < d ? NULL_STR : ( depth == d ? row.name : nameAt( d ) );
        }

        if( depth == 0 ) {
            mRootSeen = true;
            mScenarioHasName = element.hasName;
            mScenarioName = element.name;
            for( size_t i = 0; i < aCount; ++i ) {
                if( aAttributes[ i ].first == "date" ) {
                    mScenarioDate = aAttributes[ i ].second;
                }
            }
        }
        else if( depth == 1 && row.tag == mWorldTag && mWorldId < 0 ) {
            mWorldId = row.id;
            mWorldName = element.name;
            mWorldHasName = element.hasName;
        }
        else if( depth == 2 && typeIsRegion && element.hasName ) {
            mRegionNames.insert( element.name );
        }
        ++mDepth;
    }

    void characters( std::string_view aText ) {
        if( mSkipDepth > 0 ) {
            return;
        }
        if( mDepth == 0 ) {
            if( !allXmlSpace( aText ) ) {
                ++mIgnoredText;
            }
            return;
        }
        mOpen[ mDepth - 1 ].text.append( aText.data(), aText.size() );
    }

    void end( std::string_view aTag ) {
        if( mSkipDepth > 0 ) {
            --mSkipDepth;
            return;
        }
        if( mDepth == 0 || ( mOpen[ mDepth - 1 ].segment == -2 ) ) {
            fail( "an end tag </" + std::string( aTag ) + "> without its start tag" );
        }
        OpenElement& element = mOpen[ mDepth - 1 ];
        if( aTag != mTags.name( element.row.tag ) ) {
            fail( "the end tag </" + std::string( aTag ) + "> does not match <"
                  + mTags.name( element.row.tag ) + ">" );
        }
        if( mFilter && element.row.tag == mModelYearTag ) {
            mModelYears.insert( element.text );
        }
        if( !element.hasChild ) {
            emit( element, false );
        }
        else {
            noteTail( element );
            const int32_t endId = mNextId;
            if( element.segment == mSegment ) {
                NodeRow& row = mRows[ element.rowIndex ];
                row.endId = endId;
                row.flags |= HAS_END;
            }
            else if( element.segment >= 0 ) {
                mPatches.push_back( { element.segment, element.row.tag, element.row.region,
                                      element.row.id, endId } );
            }
        }
        // Where BaseX inserts appended data: after /scenario/world/region[last()].
        if( mDepth == 3 && element.row.tag == mRegionTag && mOpen[ 1 ].row.tag == mWorldTag
            && mOpen[ 0 ].row.tag == mScenarioTag ) {
            mLastRegionEnd = mNextId;
        }
        element.text.clear();
        --mDepth;
    }

    //! Start a new segment after the current rows were spilled.
    void resetSegment() {
        mRows.clear();
        mArena.clear();
        ++mSegment;
    }

    std::string_view str( const StrRef& aRef ) const {
        return std::string_view( mArena.data() + aRef.offset, size_t( aRef.length ) );
    }

    size_t depth() const { return mDepth; }

    NameTable& mTags;
    NameTable& mRegions;
    const bool mChop;
    const bool mFilter;
    size_t mSkipDepth = 0;
    size_t mFilteredElements = 0;
    std::set<std::string> mModelYears;
    int32_t mNextId;
    std::vector<NodeRow> mRows;
    std::string mArena;
    int mSegment = 0;
    std::vector<EndPatch> mPatches;
    std::vector<bool> mYearSeen;
    std::set<std::string> mRegionNames;
    bool mRootSeen = false;
    std::string mScenarioName;
    bool mScenarioHasName = false;
    std::string mScenarioDate;
    int32_t mWorldId = -1;
    std::string mWorldName;
    bool mWorldHasName = false;
    int32_t mLastRegionEnd = -1;
    bool mHaveModelVersion = false;
    std::string mModelVersion;
    size_t mIgnoredText = 0;
    uint32_t mRegionTag;
    uint32_t mWorldTag;
    uint32_t mScenarioTag;
    uint32_t mModelVersionTag;
    uint32_t mModelYearTag;

private:
    /*!
     * \brief GCAM's default output filter (output/queries/filters/default_filter.xml,
     *        applied by the BaseX writer before storing): land-use-change-emission
     *        only for model years; above-gross-positive-luc,
     *        above-land-use-change-emission, below-land-use-change-emission and
     *        above-ground-carbon-stock not at all. Model years are the texts of the
     *        model-year elements seen so far, compared as strings with @year.
     */
    bool filtered( std::string_view aTag, const Attributes& aAttributes, size_t aCount ) const {
        if( aTag == "above-gross-positive-luc" || aTag == "above-land-use-change-emission"
            || aTag == "below-land-use-change-emission" || aTag == "above-ground-carbon-stock" ) {
            return true;
        }
        if( aTag == "land-use-change-emission" ) {
            for( size_t i = 0; i < aCount; ++i ) {
                if( aAttributes[ i ].first == "year" ) {
                    return mModelYears.find( aAttributes[ i ].second ) == mModelYears.end();
                }
            }
            return true;
        }
        return false;
    }

    StrRef store( std::string_view aText ) {
        StrRef ref;
        ref.offset = static_cast<uint32_t>( mArena.size() );
        ref.length = static_cast<int32_t>( aText.size() );
        mArena.append( aText.data(), aText.size() );
        return ref;
    }

    StrRef nameAt( size_t aDepth ) {
        OpenElement& element = mOpen[ aDepth ];
        if( !element.hasName ) {
            return NULL_STR;
        }
        if( element.nameSegment != mSegment ) {
            element.nameRef = store( element.name );
            element.nameSegment = mSegment;
        }
        return element.nameRef;
    }

    void noteTail( OpenElement& aElement ) {
        // Text after a child element (mixed content) has no place in the format.
        if( !allXmlSpace( aElement.text ) ) {
            ++mIgnoredText;
        }
        aElement.text.clear();
    }

    void emit( OpenElement& aElement, bool aContainer ) {
        NodeRow& row = aElement.row;
        std::string_view text( aElement.text );
        if( !allXmlSpace( text ) ) {
            if( mChop ) {
                text = trimXmlSpace( text );
            }
            double value = 0.0;
            if( parsePythonFloat( text, value ) ) {
                row.value = value;
                row.flags |= HAS_VALUE;
                char repr[ 48 ];
                const size_t length = pythonRepr( value, repr );
                if( std::string_view( repr, length ) != text ) {
                    row.text = store( text );
                }
            }
            else {
                row.text = store( text );
            }
        }
        if( aContainer ) {
            row.flags |= IS_CONTAINER;
        }
        if( row.flags & HAS_YEAR ) {
            mYearSeen[ size_t( int( row.year ) + 32768 ) ] = true;
        }
        if( !mHaveModelVersion && row.depth == 1 && row.tag == mModelVersionTag ) {
            mHaveModelVersion = true;
            if( row.text.length >= 0 ) {
                std::string_view version = str( row.text );
                while( !version.empty() && isPythonSpace( static_cast<unsigned char>( version.front() ) ) ) {
                    version.remove_prefix( 1 );
                }
                while( !version.empty() && isPythonSpace( static_cast<unsigned char>( version.back() ) ) ) {
                    version.remove_suffix( 1 );
                }
                mModelVersion = std::string( version );
            }
        }
        aElement.rowIndex = mRows.size();
        aElement.segment = mSegment;
        mRows.push_back( row );
    }

    std::vector<OpenElement> mOpen;
    size_t mDepth = 0;
    std::string mOrder;
    std::string mJson;
    std::vector<size_t> mOther;
};

// ---------------------------------------------------------------------------
// Memory for Arrow.
// ---------------------------------------------------------------------------

#ifdef _WIN32
/*!
 * \brief An Arrow memory pool on the Windows process heap.
 * \details gcam.exe replaces malloc with TBB's scalable allocator (tbbmalloc_proxy).
 *          Arrow's default pool allocates through malloc, and with the proxy in place
 *          the Parquet step takes several times longer (2.3 min instead of 27.7 s for a
 *          2100 run). HeapAlloc is not replaced by the proxy, so Arrow's buffers are
 *          taken from the process heap directly, as plain malloc would.
 */
class HeapPool : public arrow::MemoryPool {
public:
    arrow::Status Allocate( int64_t aSize, int64_t aAlignment, uint8_t** aOut ) override {
        // Room for the alignment and for the pointer HeapFree needs, stored just
        // before the aligned block.
        const size_t total = size_t( aSize > 0 ? aSize : 1 ) + size_t( aAlignment ) + sizeof( void* );
        void* raw = HeapAlloc( GetProcessHeap(), 0, total );
        if( !raw ) {
            return arrow::Status::OutOfMemory( "HeapAlloc of ", aSize, " bytes failed" );
        }
        const uintptr_t aligned = ( reinterpret_cast<uintptr_t>( raw ) + sizeof( void* ) + uintptr_t( aAlignment ) - 1 )
                                  & ~( uintptr_t( aAlignment ) - 1 );
        reinterpret_cast<void**>( aligned )[ -1 ] = raw;
        *aOut = reinterpret_cast<uint8_t*>( aligned );
        mBytes += aSize;
        mTotalBytes += aSize;
        ++mAllocations;
        return arrow::Status::OK();
    }

    arrow::Status Reallocate( int64_t aOldSize, int64_t aNewSize, int64_t aAlignment, uint8_t** aPtr ) override {
        uint8_t* fresh = nullptr;
        ARROW_RETURN_NOT_OK( Allocate( aNewSize, aAlignment, &fresh ) );
        std::memcpy( fresh, *aPtr, size_t( std::min( aOldSize, aNewSize ) ) );
        Free( *aPtr, aOldSize, aAlignment );
        *aPtr = fresh;
        return arrow::Status::OK();
    }

    void Free( uint8_t* aBuffer, int64_t aSize, int64_t ) override {
        HeapFree( GetProcessHeap(), 0, reinterpret_cast<void**>( aBuffer )[ -1 ] );
        mBytes -= aSize;
    }

    int64_t bytes_allocated() const override { return mBytes; }
    int64_t total_bytes_allocated() const override { return mTotalBytes; }
    int64_t num_allocations() const override { return mAllocations; }
    std::string backend_name() const override { return "process heap"; }

private:
    std::atomic<int64_t> mBytes{ 0 };
    std::atomic<int64_t> mTotalBytes{ 0 };
    std::atomic<int64_t> mAllocations{ 0 };
};
#endif

//! The memory pool for all of the writer's Arrow buffers.
arrow::MemoryPool* heapPool() {
#ifdef _WIN32
    static HeapPool pool;
    return &pool;
#else
    return arrow::default_memory_pool();
#endif
}

// ---------------------------------------------------------------------------
// Arrow schemas, batches and writer properties.
// ---------------------------------------------------------------------------

std::shared_ptr<arrow::Schema> nodeSchema() {
    using arrow::field;
    return arrow::schema( {
        field( "parent", arrow::int32() ), field( "depth", arrow::int16() ), field( "tag", arrow::utf8() ),
        field( "name", arrow::utf8() ), field( "type", arrow::utf8() ), field( "year", arrow::int16() ),
        field( "vintage", arrow::int16() ), field( "unit", arrow::utf8() ), field( "other_attrs", arrow::utf8() ),
        field( "attr_order", arrow::utf8() ), field( "value", arrow::float64() ), field( "text", arrow::utf8() ),
        field( "region", arrow::utf8() ), field( "level3", arrow::utf8() ), field( "level4", arrow::utf8() ),
        field( "level5", arrow::utf8() ), field( "id", arrow::int32() ), field( "end_id", arrow::int32() ),
        field( "d2_id", arrow::int32() ), field( "d3_id", arrow::int32() ), field( "d4_id", arrow::int32() ),
        field( "d5_id", arrow::int32() ) } );
}

std::shared_ptr<arrow::Schema> lookupSchema() {
    using arrow::field;
    return arrow::schema( {
        field( "id", arrow::int32() ), field( "parent", arrow::int32() ), field( "tag", arrow::utf8() ),
        field( "type", arrow::utf8() ), field( "name", arrow::utf8() ), field( "year", arrow::int16() ),
        field( "vintage", arrow::int16() ), field( "unit", arrow::utf8() ), field( "other_attrs", arrow::utf8() ),
        field( "value", arrow::float64() ), field( "text", arrow::utf8() ) } );
}

//! Rows and the arena their strings live in (in memory or in a mapped spill file).
struct RowView {
    const NodeRow* rows = nullptr;
    const char* arena = nullptr;
};

//! How ids change when appended data is inserted at `at` (`count` new ids).
struct IdShift {
    int32_t at = 0;
    int32_t count = 0;
    int32_t world = -1;

    int32_t id( int32_t aId ) const {
        return count > 0 && aId >= at ? aId + count : aId;
    }

    //! End ids after the insertion point move; so do those of its ancestors.
    int32_t end( int32_t aEnd, int32_t aOwnId ) const {
        if( count == 0 ) {
            return aEnd;
        }
        const bool ancestor = aOwnId == 0 || aOwnId == world;
        return ( aEnd > at || ( aEnd == at && ancestor ) ) ? aEnd + count : aEnd;
    }
};

std::shared_ptr<arrow::Array> finishArray( arrow::ArrayBuilder& aBuilder ) {
    std::shared_ptr<arrow::Array> array;
    check( aBuilder.Finish( &array ), "finish column" );
    return array;
}

inline void appendText( arrow::StringBuilder& aBuilder, const RowView& aView, const StrRef& aRef ) {
    const arrow::Status status = aRef.length < 0 ? aBuilder.AppendNull()
                                 : aBuilder.Append( aView.arena + aRef.offset, aRef.length );
    if( !status.ok() ) {
        check( status, "string column" );
    }
}

inline void appendString( arrow::StringBuilder& aBuilder, const std::string& aText ) {
    const arrow::Status status = aBuilder.Append( aText );
    if( !status.ok() ) {
        check( status, "string column" );
    }
}

//! Builds node file record batches row by row (one batch per row group).
class NodeBatchBuilder {
public:
    NodeBatchBuilder( const std::shared_ptr<arrow::Schema>& aSchema, const NameTable& aTags,
                      const NameTable& aRegions, int64_t aCapacity )
    : mSchema( aSchema ), mTags( aTags ), mRegions( aRegions ), mCapacity( aCapacity ), mRows( 0 )
    {
        reserve();
    }

    void add( const RowView& aView, const NodeRow& r, bool aHasEnd, int32_t aEnd, const IdShift& aShift ) {
        mParent.UnsafeAppend( aShift.id( r.parent ) );
        mDepth.UnsafeAppend( r.depth );
        appendString( mTag, mTags.name( r.tag ) );
        appendText( mName, aView, r.name );
        appendText( mType, aView, r.type );
        if( r.flags & HAS_YEAR ) mYear.UnsafeAppend( r.year ); else mYear.UnsafeAppendNull();
        if( r.flags & HAS_VINTAGE ) mVintage.UnsafeAppend( r.vintage ); else mVintage.UnsafeAppendNull();
        appendText( mUnit, aView, r.unit );
        appendText( mOther, aView, r.otherAttrs );
        appendText( mOrder, aView, r.attrOrder );
        if( r.flags & HAS_VALUE ) mValue.UnsafeAppend( r.value ); else mValue.UnsafeAppendNull();
        appendText( mText, aView, r.text );
        if( r.region ) {
            appendString( mRegion, mRegions.name( r.region - 1 ) );
        }
        else {
            check( mRegion.AppendNull(), "region" );
        }
        appendText( mLevel3, aView, r.level[ 0 ] );
        appendText( mLevel4, aView, r.level[ 1 ] );
        appendText( mLevel5, aView, r.level[ 2 ] );
        mId.UnsafeAppend( aShift.id( r.id ) );
        if( aHasEnd ) mEnd.UnsafeAppend( aShift.end( aEnd, r.id ) ); else mEnd.UnsafeAppendNull();
        mD2.UnsafeAppend( aShift.id( r.ancestor[ 0 ] ) );
        mD3.UnsafeAppend( aShift.id( r.ancestor[ 1 ] ) );
        mD4.UnsafeAppend( aShift.id( r.ancestor[ 2 ] ) );
        mD5.UnsafeAppend( aShift.id( r.ancestor[ 3 ] ) );
        ++mRows;
    }

    int64_t rows() const { return mRows; }

    std::shared_ptr<arrow::RecordBatch> finish() {
        std::vector<std::shared_ptr<arrow::Array> > columns = {
            finishArray( mParent ), finishArray( mDepth ), finishArray( mTag ), finishArray( mName ),
            finishArray( mType ), finishArray( mYear ), finishArray( mVintage ), finishArray( mUnit ),
            finishArray( mOther ), finishArray( mOrder ), finishArray( mValue ), finishArray( mText ),
            finishArray( mRegion ), finishArray( mLevel3 ), finishArray( mLevel4 ), finishArray( mLevel5 ),
            finishArray( mId ), finishArray( mEnd ), finishArray( mD2 ), finishArray( mD3 ),
            finishArray( mD4 ), finishArray( mD5 ) };
        std::shared_ptr<arrow::RecordBatch> batch = arrow::RecordBatch::Make( mSchema, mRows, columns );
        mRows = 0;
        reserve();
        return batch;
    }

private:
    void reserve() {
        for( arrow::ArrayBuilder* b : std::initializer_list<arrow::ArrayBuilder*>{
                 &mParent, &mId, &mEnd, &mD2, &mD3, &mD4, &mD5, &mDepth, &mYear, &mVintage, &mValue, &mTag,
                 &mName, &mType, &mUnit, &mOther, &mOrder, &mText, &mRegion, &mLevel3, &mLevel4, &mLevel5 } ) {
            check( b->Reserve( mCapacity ), "reserve" );
        }
    }

    std::shared_ptr<arrow::Schema> mSchema;
    const NameTable& mTags;
    const NameTable& mRegions;
    const int64_t mCapacity;
    int64_t mRows;
    arrow::Int32Builder mParent{ heapPool() }, mId{ heapPool() }, mEnd{ heapPool() }, mD2{ heapPool() }, mD3{ heapPool() }, mD4{ heapPool() }, mD5{ heapPool() };
    arrow::Int16Builder mDepth{ heapPool() }, mYear{ heapPool() }, mVintage{ heapPool() };
    arrow::DoubleBuilder mValue{ heapPool() };
    arrow::StringBuilder mTag{ heapPool() }, mName{ heapPool() }, mType{ heapPool() }, mUnit{ heapPool() }, mOther{ heapPool() }, mOrder{ heapPool() }, mText{ heapPool() }, mRegion{ heapPool() }, mLevel3{ heapPool() }, mLevel4{ heapPool() }, mLevel5{ heapPool() };
};

//! Builds lookup file record batches row by row.
class LookupBatchBuilder {
public:
    LookupBatchBuilder( const std::shared_ptr<arrow::Schema>& aSchema, const NameTable& aTags, int64_t aCapacity )
    : mSchema( aSchema ), mTags( aTags ), mCapacity( aCapacity ), mRows( 0 )
    {
        reserve();
    }

    void add( const RowView& aView, const NodeRow& r, const IdShift& aShift ) {
        mId.UnsafeAppend( aShift.id( r.id ) );
        mParent.UnsafeAppend( aShift.id( r.parent ) );
        appendString( mTag, mTags.name( r.tag ) );
        appendText( mType, aView, r.type );
        appendText( mName, aView, r.name );
        if( r.flags & HAS_YEAR ) mYear.UnsafeAppend( r.year ); else mYear.UnsafeAppendNull();
        if( r.flags & HAS_VINTAGE ) mVintage.UnsafeAppend( r.vintage ); else mVintage.UnsafeAppendNull();
        appendText( mUnit, aView, r.unit );
        appendText( mOther, aView, r.otherAttrs );
        if( r.flags & HAS_VALUE ) mValue.UnsafeAppend( r.value ); else mValue.UnsafeAppendNull();
        appendText( mText, aView, r.text );
        ++mRows;
    }

    int64_t rows() const { return mRows; }

    std::shared_ptr<arrow::RecordBatch> finish() {
        std::vector<std::shared_ptr<arrow::Array> > columns = {
            finishArray( mId ), finishArray( mParent ), finishArray( mTag ), finishArray( mType ),
            finishArray( mName ), finishArray( mYear ), finishArray( mVintage ), finishArray( mUnit ),
            finishArray( mOther ), finishArray( mValue ), finishArray( mText ) };
        std::shared_ptr<arrow::RecordBatch> batch = arrow::RecordBatch::Make( mSchema, mRows, columns );
        mRows = 0;
        reserve();
        return batch;
    }

private:
    void reserve() {
        for( arrow::ArrayBuilder* b : std::initializer_list<arrow::ArrayBuilder*>{
                 &mId, &mParent, &mYear, &mVintage, &mValue, &mTag, &mType, &mName, &mUnit, &mOther, &mText } ) {
            check( b->Reserve( mCapacity ), "reserve" );
        }
    }

    std::shared_ptr<arrow::Schema> mSchema;
    const NameTable& mTags;
    const int64_t mCapacity;
    int64_t mRows;
    arrow::Int32Builder mId{ heapPool() }, mParent{ heapPool() };
    arrow::Int16Builder mYear{ heapPool() }, mVintage{ heapPool() };
    arrow::DoubleBuilder mValue{ heapPool() };
    arrow::StringBuilder mTag{ heapPool() }, mType{ heapPool() }, mName{ heapPool() }, mUnit{ heapPool() }, mOther{ heapPool() }, mText{ heapPool() };
};

/*!
 * \brief Parquet settings of the v1 stores: Zstandard level 6, dictionary pages
 *        for strings only, DELTA_BINARY_PACKED integers, statistics on.
 */
std::shared_ptr<parquet::WriterProperties> parquetProperties( const arrow::Schema& aSchema, int64_t aRowGroupRows ) {
    parquet::WriterProperties::Builder builder;
    builder.memory_pool( heapPool() )
        ->compression( parquet::Compression::ZSTD )
        ->compression_level( PARQUET_ZSTD_LEVEL )
        ->max_row_group_length( aRowGroupRows )
        ->enable_statistics()
        ->version( parquet::ParquetVersion::PARQUET_2_6 )
        ->data_page_version( parquet::ParquetDataPageVersion::V1 )
        ->disable_dictionary();
    for( const std::shared_ptr<arrow::Field>& f : aSchema.fields() ) {
        const arrow::Type::type type = f->type()->id();
        if( type == arrow::Type::STRING ) {
            builder.enable_dictionary( f->name() );
        }
        else if( type == arrow::Type::INT32 || type == arrow::Type::INT16 ) {
            builder.encoding( f->name(), parquet::Encoding::DELTA_BINARY_PACKED );
        }
    }
    return builder.build();
}

//! Arrow settings: keep the Arrow schema in the file; encode columns in parallel.
std::shared_ptr<parquet::ArrowWriterProperties> arrowProperties() {
    return parquet::ArrowWriterProperties::Builder().store_schema()->set_use_threads( true )->build();
}

std::string storeFolderName( const fs::path& aStore ) {
    std::string name = pathUtf8( aStore.filename() );
    if( name.empty() ) {
        name = pathUtf8( aStore.parent_path().filename() );
    }
    return name;
}

//! The data file name for a store folder: its name without a trailing "_parquetdb".
std::string storeBaseName( const fs::path& aStore ) {
    std::string base = storeFolderName( aStore );
    const std::string suffix = "_parquetdb";
    if( base.size() > suffix.size() && base.compare( base.size() - suffix.size(), suffix.size(), suffix ) == 0 ) {
        base.erase( base.size() - suffix.size() );
    }
    if( base.empty() ) {
        fail( "the store location has no folder name" );
    }
    return base;
}

/*!
 * \brief A run of rows in a spill file, compressed in one piece together with its
 *        own copy of the strings its rows use.
 */
struct PackedRows {
    int segment;
    int64_t offset;
    int64_t bytes;
    int64_t rows;
    int64_t arenaBytes;
};

//! The rows of one (tag, region) of one spilled segment, in id order.
struct Block {
    uint32_t tag;
    uint32_t region;
    PackedRows packed;
    int32_t firstId;
    int32_t lastId;
};

//! Reads packed rows back (one per thread: it keeps its own codec and buffer).
class PackedReader {
public:
    explicit PackedReader( const std::vector<std::shared_ptr<arrow::io::ReadableFile> >& aFiles )
    : mFiles( aFiles ),
      mCodec( unwrap( arrow::util::Codec::Create( arrow::Compression::ZSTD, SPILL_ZSTD_LEVEL ), "spill codec" ) )
    {
    }

    RowView read( const PackedRows& aPacked ) {
        const std::shared_ptr<arrow::Buffer> packed = unwrap(
            mFiles[ size_t( aPacked.segment ) ]->ReadAt( aPacked.offset, aPacked.bytes ), "read spill" );
        const int64_t rawBytes = aPacked.rows * int64_t( sizeof( NodeRow ) ) + aPacked.arenaBytes;
        mRaw.resize( size_t( rawBytes ) / sizeof( uint64_t ) + 1 );
        const int64_t unpacked = unwrap( mCodec->Decompress( packed->size(), packed->data(), rawBytes,
                                                             reinterpret_cast<uint8_t*>( mRaw.data() ) ), "unpack spill" );
        if( unpacked != rawBytes ) {
            fail( "a spilled block has the wrong size" );
        }
        RowView view;
        view.rows = reinterpret_cast<const NodeRow*>( mRaw.data() );
        view.arena = reinterpret_cast<const char*>( mRaw.data() ) + aPacked.rows * int64_t( sizeof( NodeRow ) );
        return view;
    }

private:
    const std::vector<std::shared_ptr<arrow::io::ReadableFile> >& mFiles;
    std::unique_ptr<arrow::util::Codec> mCodec;
    std::vector<uint64_t> mRaw;   // 8-byte aligned: the rows, then their arena
};

const size_t STAGING_BYTES = size_t( 1 ) << 20;
const size_t QUEUE_LIMIT_BYTES = size_t( 64 ) << 20;

} // namespace

// ---------------------------------------------------------------------------
// The writer shared by all copies of the sink.
// ---------------------------------------------------------------------------

struct XMLDBParquetSink::Writer {
    Writer( const std::string& aStore, const std::string& aDocument, std::ostream& aLog )
    : mLog( aLog ), mStore( utf8Path( aStore ) ), mDocument( aDocument ),
      mBuilder( mTags, mRegions, true, true, 0 ), mNodeSchema( nodeSchema() ), mLookupSchema( lookupSchema() ),
      mStarted( std::chrono::steady_clock::now() ), mStartedUtc( utcNow() )
    {
    }

    ~Writer() {
        stopParser();
    }

    struct MainHandler {
        Writer& mWriter;
        void start( std::string_view aTag, const Attributes& aAttributes, size_t aCount ) {
            mWriter.mBuilder.start( aTag, aAttributes, aCount );
        }
        void characters( std::string_view aText ) {
            mWriter.mBuilder.characters( aText );
        }
        void end( std::string_view aTag ) {
            mWriter.mBuilder.end( aTag );
            if( mWriter.mBuilder.mRows.size() >= SEGMENT_ROWS || mWriter.mBuilder.mArena.size() >= SEGMENT_ARENA_BYTES ) {
                mWriter.spillSegment();
            }
        }
    };

    struct AppendHandler {
        NodeBuilder& mBuilder;
        void start( std::string_view aTag, const Attributes& aAttributes, size_t aCount ) {
            mBuilder.start( aTag, aAttributes, aCount );
        }
        void characters( std::string_view aText ) {
            mBuilder.characters( aText );
        }
        void end( std::string_view aTag ) {
            mBuilder.end( aTag );
        }
    };

    //! Report a failure (call on the model's thread only).
    void failWith( const std::string& aMessage ) {
        mFailed = true;
        mLog << "Parquet output failed: " << aMessage << std::endl;
        if( !mWorkDir.empty() ) {
            mLog << "Parquet output: the unfinished files are kept in " << pathUtf8( mWorkDir ) << std::endl;
        }
    }

    // ----- The parsing thread. The model hands over the XML in 1 MB chunks, so
    // ----- that writing the XML and reading it overlap.

    void startParser() {
        mParser = std::thread( [ this ]() { parse(); } );
    }

    void handOver() {
        if( mStaging.empty() ) {
            return;
        }
        if( !mParser.joinable() ) {
            startParser();
        }
        std::unique_lock<std::mutex> lock( mQueueMutex );
        mQueueChanged.wait( lock, [ this ]() { return mQueuedBytes < QUEUE_LIMIT_BYTES || mParserDone; } );
        if( mParserDone ) {
            mStaging.clear();
            return;
        }
        mQueuedBytes += mStaging.size();
        mQueue.push_back( std::move( mStaging ) );
        mStaging = std::string();
        mStaging.reserve( STAGING_BYTES + ( size_t( 1 ) << 16 ) );
        lock.unlock();
        mQueueChanged.notify_all();
    }

    void parse() {
        try {
            MainHandler handler{ *this };
            while( true ) {
                std::string chunk;
                bool done = false;
                {
                    std::unique_lock<std::mutex> lock( mQueueMutex );
                    mQueueChanged.wait( lock, [ this ]() { return !mQueue.empty() || mInputDone; } );
                    if( mQueue.empty() ) {
                        done = true;
                    }
                    else {
                        chunk = std::move( mQueue.front() );
                        mQueue.pop_front();
                        mQueuedBytes -= chunk.size();
                    }
                }
                mQueueChanged.notify_all();
                if( done ) {
                    break;
                }
                mTokenizer.feed( chunk.data(), chunk.size(), false, handler );
            }
            mTokenizer.feed( nullptr, 0, true, handler );
            if( !mBuilder.mRootSeen ) {
                fail( "no XML was written" );
            }
            if( mBuilder.depth() != 0 ) {
                fail( "the XML ends inside an element" );
            }
            spillSegment();
        }
        catch( const std::exception& error ) {
            mParserError = error.what();
            mFailed = true;
        }
        {
            std::lock_guard<std::mutex> lock( mQueueMutex );
            mParserDone = true;
            mQueue.clear();
            mQueuedBytes = 0;
        }
        mQueueChanged.notify_all();
    }

    void stopParser() {
        if( mParser.joinable() ) {
            {
                std::lock_guard<std::mutex> lock( mQueueMutex );
                mInputDone = true;
            }
            mQueueChanged.notify_all();
            mParser.join();
        }
    }

    void write( const char* aData, size_t aLength ) {
        if( mFailed || mFinished ) {
            return;
        }
        mStaging.append( aData, aLength );
        if( mStaging.size() >= STAGING_BYTES ) {
            handOver();
        }
    }

    bool finish() {
        if( mFinished ) {
            return !mFailed;
        }
        mFinished = true;
        if( !mFailed ) {
            handOver();
            if( !mParser.joinable() ) {
                startParser();
            }
        }
        stopParser();
        if( mFailed ) {
            failWith( mParserError.empty() ? std::string( "reading the XML stopped" ) : mParserError );
            return false;
        }
        mParseSeconds = std::chrono::duration<double>( std::chrono::steady_clock::now() - mStarted ).count();
        mLog << "Parquet output: " << mNodeRows << " rows read from the XML in " << formatSeconds( mParseSeconds )
             << " (" << mSegments << " segments; " << formatSeconds( mSpillSeconds ) << " spent spilling "
             << ( mSpillBytes + 500000 ) / 1000000 << " MB, " << ( mSpillRawBytes + 500000 ) / 1000000
             << " MB before compression)." << std::endl;
        if( mBuilder.mFilteredElements > 0 ) {
            mLog << "Parquet output: " << mBuilder.mFilteredElements
                 << " elements were left out by GCAM's default output filter, as for BaseX." << std::endl;
        }
        reportIgnored( mBuilder, mTokenizer );
        return true;
    }

    bool appendData( const std::string& aData ) {
        if( !mFinished ) {
            finish();
        }
        if( mFailed || mClosed ) {
            return false;
        }
        try {
            if( mAppended ) {
                fail( "data can be appended only once per scenario" );
            }
            if( mBuilder.mWorldId < 0 || mBuilder.mLastRegionEnd < 0 ) {
                fail( "there is no /scenario/world/region to append the data after" );
            }
            mAppended.reset( new NodeBuilder( mTags, mRegions, false, false, mBuilder.mLastRegionEnd ) );
            mAppended->pushPrefix( mBuilder.mScenarioTag, 0, mBuilder.mScenarioName, mBuilder.mScenarioHasName );
            mAppended->pushPrefix( mBuilder.mWorldTag, mBuilder.mWorldId, mBuilder.mWorldName, mBuilder.mWorldHasName );
            XmlTokenizer tokenizer;
            AppendHandler handler{ *mAppended };
            tokenizer.feed( aData.data(), aData.size(), true, handler );
            if( mAppended->depth() != 2 ) {
                fail( "the appended XML is not complete" );
            }
            mInsertAt = mBuilder.mLastRegionEnd;
            mInsertCount = mAppended->mNextId - mInsertAt;
            if( int64_t( mBuilder.mNextId ) + mInsertCount >= MAX_ID ) {
                fail( "too many elements for 32-bit ids" );
            }
            mLog << "Parquet output: " << mInsertCount << " appended rows will follow the last region." << std::endl;
            reportIgnored( *mAppended, tokenizer );
            return true;
        }
        catch( const std::exception& error ) {
            mAppended.reset();
            mInsertCount = 0;
            failWith( error.what() );
            return false;
        }
    }

    bool finalizeAndClose() {
        if( mClosed ) {
            return !mFailed;
        }
        if( !mFinished ) {
            finish();
        }
        mClosed = true;
        if( mFailed ) {
            return false;
        }
        try {
            const auto writeStart = std::chrono::steady_clock::now();
            ensureWorkDir();
            const std::string base = storeBaseName( mStore );
            const std::string dataName = base + ".parquet";
            const std::string lookupName = base + "_lookup.parquet";
            const fs::path dataPath = mWorkDir / utf8Path( dataName );
            const fs::path lookupPath = mWorkDir / utf8Path( lookupName );
            int64_t rows = 0;
            {
                std::vector<std::shared_ptr<arrow::io::ReadableFile> > files;
                for( int s = 0; s < mSegments; ++s ) {
                    files.push_back( unwrap( arrow::io::ReadableFile::Open( pathUtf8( partPath( s ) ), heapPool() ), "open spill" ) );
                }
                // The two files are written at the same time; each also encodes its
                // columns in parallel.
                std::future<void> lookup = std::async( std::launch::async, [ & ]() {
                    writeLookupFile( lookupPath, files );
                } );
                std::exception_ptr nodeError;
                try {
                    rows = writeNodeFile( dataPath, files );
                }
                catch( ... ) {
                    nodeError = std::current_exception();
                }
                lookup.get();
                if( nodeError ) {
                    std::rethrow_exception( nodeError );
                }
                for( auto& file : files ) {
                    check( file->Close(), "close spill" );
                }
            }
            const auto filesDone = std::chrono::steady_clock::now();
            for( int s = 0; s < mSegments; ++s ) {
                fs::remove( partPath( s ) );
            }

            const uintmax_t dataBytes = fs::file_size( dataPath );
            const uintmax_t lookupBytes = fs::file_size( lookupPath );
            const std::string dataHash = sha256File( dataPath );
            const std::string lookupHash = sha256File( lookupPath );

            // Store facts as the converter records them.
            std::vector<bool> years = mBuilder.mYearSeen;
            std::set<std::string> regions = mBuilder.mRegionNames;
            if( mAppended ) {
                for( size_t i = 0; i < years.size(); ++i ) {
                    if( mAppended->mYearSeen[ i ] ) {
                        years[ i ] = true;
                    }
                }
                regions.insert( mAppended->mRegionNames.begin(), mAppended->mRegionNames.end() );
            }
            const std::string scenarioName = mBuilder.mScenarioHasName ? mBuilder.mScenarioName : std::string();
            const std::string& date = mBuilder.mScenarioDate;

            JsonValue dataset = jsonObject();
            dataset.set( "name", jsonString( scenarioName ) );
            dataset.set( "format", jsonString( NODE_FORMAT ) );
            dataset.set( "ready", jsonBool( true ) );
            dataset.set( "status", jsonString( "ready" ) );
            dataset.set( "started_utc", jsonString( mStartedUtc ) );
            dataset.set( "data_path", jsonString( dataName ) );
            dataset.set( "structure_path", jsonString( lookupName ) );
            JsonValue scenarios = jsonArray();
            JsonValue scenarioEntry = jsonObject();
            scenarioEntry.set( "name", jsonString( scenarioName ) );
            scenarioEntry.set( "date", jsonString( date ) );
            scenarios.items.push_back( scenarioEntry );
            dataset.set( "scenarios", scenarios );
            JsonValue regionList = jsonArray();
            for( const std::string& region : regions ) {
                regionList.items.push_back( jsonString( region ) );
            }
            dataset.set( "regions", regionList );
            JsonValue yearList = jsonArray();
            for( size_t i = 0; i < years.size(); ++i ) {
                if( years[ i ] ) {
                    yearList.items.push_back( jsonNumber( static_cast<long long>( i ) - 32768 ) );
                }
            }
            dataset.set( "years", yearList );
            dataset.set( "model_version", jsonString( mBuilder.mModelVersion ) );
            dataset.set( "row_count", jsonNumber( rows ) );
            dataset.set( "data_bytes", jsonNumber( static_cast<long long>( dataBytes ) ) );
            dataset.set( "structure_bytes", jsonNumber( static_cast<long long>( lookupBytes ) ) );
            dataset.set( "mandatory_data_bytes", jsonNumber( static_cast<long long>( dataBytes + lookupBytes ) ) );
            dataset.set( "finished_utc", jsonString( utcNow() ) );
            JsonValue files = jsonObject();
            JsonValue dataFile = jsonObject();
            dataFile.set( "bytes", jsonNumber( static_cast<long long>( dataBytes ) ) );
            dataFile.set( "sha256", jsonString( dataHash ) );
            JsonValue lookupFile = jsonObject();
            lookupFile.set( "bytes", jsonNumber( static_cast<long long>( lookupBytes ) ) );
            lookupFile.set( "sha256", jsonString( lookupHash ) );
            files.set( dataName, dataFile );
            files.set( lookupName, lookupFile );
            JsonValue publication = jsonObject();
            publication.set( "files", files );
            dataset.set( "publication", publication );
            writeJsonFile( mWorkDir / "dataset.json", dataset );

            // The collection: read it before the scenario folder is published.
            const fs::path collectionPath = mStore / "collection.json";
            JsonValue collection;
            if( fs::exists( collectionPath ) ) {
                collection = readJsonFile( collectionPath );
                const JsonValue* format = collection.find( "format" );
                if( collection.kind != JsonValue::OBJECT || !format || format->text != COLLECTION_FORMAT ) {
                    fail( pathUtf8( collectionPath ) + " is not a " + COLLECTION_FORMAT + " file" );
                }
            }
            else {
                collection = jsonObject();
                collection.set( "format", jsonString( COLLECTION_FORMAT ) );
                collection.set( "ready", jsonBool( false ) );
                collection.set( "name", jsonString( storeFolderName( mStore ) ) );
                collection.set( "scenarios", jsonArray() );
                collection.set( "selected_document_ids", jsonArray() );
            }
            std::string identity = "[";
            appendPythonJsonString( identity, mDocument );
            identity += ", ";
            appendPythonJsonString( identity, scenarioName );
            identity += ", ";
            appendPythonJsonString( identity, date );
            identity += "]";
            const std::string documentId = sha256Text( identity );
            JsonValue* scenarioList = collection.find( "scenarios" );
            if( !scenarioList || scenarioList->kind != JsonValue::ARRAY ) {
                fail( pathUtf8( collectionPath ) + " has no scenario list" );
            }
            for( JsonValue& item : scenarioList->items ) {
                JsonValue* existing = item.find( "document_id" );
                if( existing && existing->text == documentId ) {
                    fail( "the store already holds the document " + mDocument );
                }
            }
            if( fs::exists( mFinalDir ) ) {
                fail( pathUtf8( mFinalDir ) + " already exists" );
            }
            fs::rename( mWorkDir, mFinalDir );
            mWorkDir.clear();

            JsonValue item = jsonObject();
            item.set( "folder", jsonString( mFolderName ) );
            item.set( "path", jsonString( pathUtf8( fs::absolute( mFinalDir ) ) ) );
            item.set( "name", jsonString( scenarioName ) );
            item.set( "display_name", jsonString( scenarioName.empty() ? std::string( "scenario" ) : scenarioName ) );
            item.set( "date", jsonString( date ) );
            item.set( "document", jsonString( mDocument ) );
            item.set( "document_id", jsonString( documentId ) );
            scenarioList->items.push_back( item );
            JsonValue* selected = collection.find( "selected_document_ids" );
            if( !selected || selected->kind != JsonValue::ARRAY ) {
                selected = &collection.set( "selected_document_ids", jsonArray() );
            }
            selected->items.push_back( jsonString( documentId ) );
            collection.set( "ready", jsonBool( true ) );
            collection.set( "published_utc", jsonString( utcNow() ) );
            const fs::path pending = mStore / utf8Path( "collection.json." + randomHex8() + ".part" );
            writeJsonFile( pending, collection );
            fs::rename( pending, collectionPath );

            const auto end = std::chrono::steady_clock::now();
            char sizes[ 128 ];
            std::snprintf( sizes, sizeof( sizes ), "%.1f MB + %.1f MB lookup",
                           double( dataBytes ) / 1e6, double( lookupBytes ) / 1e6 );
            mLog << "Parquet output: " << rows << " rows written in "
                 << formatSeconds( std::chrono::duration<double>( end - writeStart ).count() ) << " (" << sizes
                 << "; Parquet files " << formatSeconds( std::chrono::duration<double>( filesDone - writeStart ).count() )
                 << ") to " << pathUtf8( mFinalDir ) << std::endl;
            return true;
        }
        catch( const std::exception& error ) {
            failWith( error.what() );
            return false;
        }
    }

    void reportIgnored( const NodeBuilder& aBuilder, const XmlTokenizer& aTokenizer ) {
        if( aBuilder.mIgnoredText > 0 ) {
            mLog << "Parquet output: warning: " << aBuilder.mIgnoredText
                 << " pieces of text outside leaf elements were not stored." << std::endl;
        }
        if( aTokenizer.comments() > 0 ) {
            mLog << "Parquet output: warning: " << aTokenizer.comments() << " XML comments were not stored." << std::endl;
        }
        if( aTokenizer.unknownEntities() > 0 ) {
            mLog << "Parquet output: warning: " << aTokenizer.unknownEntities()
                 << " unknown entity references were kept as text." << std::endl;
        }
    }

    fs::path partPath( int aSegment ) const {
        char name[ 32 ];
        std::snprintf( name, sizeof( name ), "part_%04d.bin", aSegment + 1 );
        return mWorkDir / name;
    }

    void ensureWorkDir() {
        if( !mWorkDir.empty() ) {
            return;
        }
        if( !mBuilder.mRootSeen ) {
            fail( "no scenario element was written" );
        }
        const std::string scenarioName = mBuilder.mScenarioHasName ? mBuilder.mScenarioName : std::string();
        mFolderName = safeFolderName( scenarioName.empty() ? std::string( "scenario" ) : scenarioName )
                      + "_" + sha256Text( mDocument ).substr( 0, 8 );
        fs::create_directories( mStore );
        mFinalDir = mStore / utf8Path( mFolderName );
        const fs::path work = mStore / utf8Path( mFolderName + "." + randomHex8() + ".part" );
        if( !fs::create_directory( work ) ) {
            fail( pathUtf8( work ) + " already exists" );
        }
        mWorkDir = work;
    }

    /*!
     * \brief Spill the current segment (parsing thread). Each (tag, region) run of
     *        its rows, and its elements with children in id order (in pieces of at
     *        most one lookup row group), is written as one compressed piece holding
     *        the rows and their own copy of the strings they use.
     */
    void spillSegment() {
        NodeBuilder& rows = mBuilder;
        if( rows.mRows.empty() ) {
            return;
        }
        const auto spillStart = std::chrono::steady_clock::now();
        ensureWorkDir();
        if( !mSpillCodec ) {
            mSpillCodec = unwrap( arrow::util::Codec::Create( arrow::Compression::ZSTD, SPILL_ZSTD_LEVEL ), "spill codec" );
        }
        const size_t n = rows.mRows.size();
        mOrder.resize( n );
        std::iota( mOrder.begin(), mOrder.end(), 0u );
        std::stable_sort( mOrder.begin(), mOrder.end(), [ &rows ]( uint32_t aLeft, uint32_t aRight ) {
            const NodeRow& l = rows.mRows[ aLeft ];
            const NodeRow& r = rows.mRows[ aRight ];
            return l.tag != r.tag ? l.tag < r.tag : l.region < r.region;
        } );
        const fs::path path = partPath( rows.mSegment );
        std::ofstream out( path, std::ios::binary | std::ios::trunc );
        int64_t offset = 0;
        size_t start = 0;
        while( start < n ) {
            const NodeRow& first = rows.mRows[ mOrder[ start ] ];
            size_t stop = start + 1;
            while( stop < n && rows.mRows[ mOrder[ stop ] ].tag == first.tag
                   && rows.mRows[ mOrder[ stop ] ].region == first.region ) {
                ++stop;
            }
            const PackedRows packed = pack( rows, mOrder.data() + start, stop - start, out, offset );
            mBlocks.push_back( { first.tag, first.region, packed, first.id, rows.mRows[ mOrder[ stop - 1 ] ].id } );
            start = stop;
        }
        mContainers.clear();
        for( uint32_t i = 0; i < n; ++i ) {
            if( rows.mRows[ i ].flags & IS_CONTAINER ) {
                mContainers.push_back( i );
                if( mContainers.size() == size_t( LOOKUP_ROW_GROUP_ROWS ) ) {
                    mLookupPieces.push_back( pack( rows, mContainers.data(), mContainers.size(), out, offset ) );
                    mContainers.clear();
                }
            }
        }
        if( !mContainers.empty() ) {
            mLookupPieces.push_back( pack( rows, mContainers.data(), mContainers.size(), out, offset ) );
        }
        out.close();
        if( !out ) {
            fail( "cannot write " + pathUtf8( path ) );
        }
        mSpillBytes += uintmax_t( offset );
        mNodeRows += int64_t( n );
        mSegments = rows.mSegment + 1;
        rows.resetSegment();
        mSpillSeconds += std::chrono::duration<double>( std::chrono::steady_clock::now() - spillStart ).count();
    }

    /*!
     * \brief Compress the rows aIndexes of the current segment, with a private copy
     *        of their strings (each distinct string once), and append them to aOut.
     */
    PackedRows pack( const NodeBuilder& aRows, const uint32_t* aIndexes, size_t aCount, std::ofstream& aOut,
                     int64_t& aOffset )
    {
        mPackRows.resize( aCount );
        mPackArena.clear();
        // A small direct-mapped cache shares repeated strings (ancestor names and
        // the like) within the piece; a miss only costs a copy.
        mRebaseKeys.assign( REBASE_SLOTS, ~uint64_t( 0 ) );
        mRebaseOffsets.resize( REBASE_SLOTS );
        const auto rebase = [ this, &aRows ]( StrRef& aRef ) {
            if( aRef.length <= 0 ) {
                aRef.offset = 0;
                return;
            }
            const uint64_t key = ( uint64_t( aRef.offset ) << 32 ) | uint32_t( aRef.length );
            const size_t slot = size_t( ( key * 0x9E3779B97F4A7C15ull ) >> 52 ) & ( REBASE_SLOTS - 1 );
            if( mRebaseKeys[ slot ] == key ) {
                aRef.offset = mRebaseOffsets[ slot ];
                return;
            }
            const uint32_t offset = static_cast<uint32_t>( mPackArena.size() );
            mPackArena.append( aRows.mArena.data() + aRef.offset, size_t( aRef.length ) );
            mRebaseKeys[ slot ] = key;
            mRebaseOffsets[ slot ] = offset;
            aRef.offset = offset;
        };
        for( size_t k = 0; k < aCount; ++k ) {
            NodeRow row = aRows.mRows[ aIndexes[ k ] ];
            rebase( row.name );
            rebase( row.type );
            rebase( row.unit );
            rebase( row.otherAttrs );
            rebase( row.attrOrder );
            rebase( row.text );
            rebase( row.level[ 0 ] );
            rebase( row.level[ 1 ] );
            rebase( row.level[ 2 ] );
            mPackRows[ k ] = row;
        }
        const int64_t rowBytes = int64_t( aCount * sizeof( NodeRow ) );
        const int64_t rawBytes = rowBytes + int64_t( mPackArena.size() );
        mPackRaw.resize( size_t( rawBytes ) );
        std::memcpy( mPackRaw.data(), mPackRows.data(), size_t( rowBytes ) );
        std::memcpy( mPackRaw.data() + rowBytes, mPackArena.data(), mPackArena.size() );
        const int64_t bound = mSpillCodec->MaxCompressedLen( rawBytes, mPackRaw.data() );
        mPackOut.resize( size_t( bound ) );
        const int64_t bytes = unwrap( mSpillCodec->Compress( rawBytes, mPackRaw.data(), bound, mPackOut.data() ),
                                      "compress spill" );
        aOut.write( reinterpret_cast<const char*>( mPackOut.data() ), std::streamsize( bytes ) );
        PackedRows packed = { mBuilder.mSegment, aOffset, bytes, int64_t( aCount ), int64_t( mPackArena.size() ) };
        aOffset += bytes;
        mSpillRawBytes += uintmax_t( rawBytes );
        return packed;
    }

    void writeBatch( parquet::arrow::FileWriter& aWriter, const std::shared_ptr<arrow::RecordBatch>& aBatch ) {
        if( aBatch->num_rows() > 0 ) {
            check( aWriter.WriteRecordBatch( *aBatch ), "write Parquet" );
        }
    }

    //! The node file: every (tag, region) in byte order (null region last), rows by id.
    int64_t writeNodeFile( const fs::path& aPath, const std::vector<std::shared_ptr<arrow::io::ReadableFile> >& aFiles ) {
        PackedReader reader( aFiles );
        std::map<std::tuple<int, uint32_t, uint32_t>, std::vector<std::pair<int32_t, int32_t> > > patches;
        for( const EndPatch& patch : mBuilder.mPatches ) {
            patches[ std::make_tuple( patch.segment, patch.tag, patch.region ) ].emplace_back( patch.id, patch.endId );
        }
        for( auto& entry : patches ) {
            std::sort( entry.second.begin(), entry.second.end() );
        }
        std::map<std::pair<uint32_t, uint32_t>, std::vector<size_t> > blocksByKey;
        for( size_t i = 0; i < mBlocks.size(); ++i ) {
            blocksByKey[ std::make_pair( mBlocks[ i ].tag, mBlocks[ i ].region ) ].push_back( i );
        }
        std::map<uint32_t, std::vector<uint32_t> > appendedByTag;
        RowView appendedView;
        if( mAppended ) {
            appendedView.rows = mAppended->mRows.data();
            appendedView.arena = mAppended->mArena.data();
            for( uint32_t i = 0; i < mAppended->mRows.size(); ++i ) {
                appendedByTag[ mAppended->mRows[ i ].tag ].push_back( i );
            }
        }
        std::vector<uint32_t> tagOrder( mTags.size() );
        std::iota( tagOrder.begin(), tagOrder.end(), 0u );
        std::sort( tagOrder.begin(), tagOrder.end(), [ this ]( uint32_t aLeft, uint32_t aRight ) {
            return mTags.name( aLeft ) < mTags.name( aRight );
        } );
        std::vector<uint32_t> regionOrder( mRegions.size() );
        std::iota( regionOrder.begin(), regionOrder.end(), 0u );
        std::sort( regionOrder.begin(), regionOrder.end(), [ this ]( uint32_t aLeft, uint32_t aRight ) {
            return mRegions.name( aLeft ) < mRegions.name( aRight );
        } );
        for( uint32_t& code : regionOrder ) {
            ++code;
        }
        regionOrder.push_back( 0 );

        std::shared_ptr<arrow::io::FileOutputStream> out = unwrap(
            arrow::io::FileOutputStream::Open( pathUtf8( aPath ) ), "open node file" );
        std::unique_ptr<parquet::arrow::FileWriter> writer = unwrap( parquet::arrow::FileWriter::Open(
            *mNodeSchema, heapPool(), out, parquetProperties( *mNodeSchema, NODE_ROW_GROUP_ROWS ),
            arrowProperties() ), "node file writer" );
        NodeBatchBuilder batch( mNodeSchema, mTags, mRegions, NODE_ROW_GROUP_ROWS );
        const IdShift shift{ mInsertAt, mInsertCount, mBuilder.mWorldId };
        const IdShift none;
        int64_t rows = 0;
        const auto emit = [ & ]( const RowView& aView, const NodeRow& aRow, bool aHasEnd, int32_t aEnd, const IdShift& aShift ) {
            batch.add( aView, aRow, aHasEnd, aEnd, aShift );
            ++rows;
            if( batch.rows() == NODE_ROW_GROUP_ROWS ) {
                writeBatch( *writer, batch.finish() );
            }
        };
        const auto emitAppended = [ & ]( const std::vector<uint32_t>& aIndexes ) {
            for( uint32_t i : aIndexes ) {
                const NodeRow& row = mAppended->mRows[ i ];
                emit( appendedView, row, ( row.flags & HAS_END ) != 0, row.endId, none );
            }
        };
        for( uint32_t tag : tagOrder ) {
            for( uint32_t region : regionOrder ) {
                const auto found = blocksByKey.find( std::make_pair( tag, region ) );
                const auto appended = region == 0 ? appendedByTag.find( tag ) : appendedByTag.end();
                const bool hasAppended = appended != appendedByTag.end();
                if( found == blocksByKey.end() && !hasAppended ) {
                    continue;
                }
                bool inserted = !hasAppended;
                if( found != blocksByKey.end() ) {
                    for( size_t blockIndex : found->second ) {
                        const Block& block = mBlocks[ blockIndex ];
                        const RowView view = reader.read( block.packed );
                        const NodeRow* blockRows = view.rows;
                        const auto patch = patches.find( std::make_tuple( block.packed.segment, block.tag, block.region ) );
                        const std::pair<int32_t, int32_t>* nextPatch = nullptr;
                        const std::pair<int32_t, int32_t>* lastPatch = nullptr;
                        if( patch != patches.end() ) {
                            nextPatch = patch->second.data();
                            lastPatch = nextPatch + patch->second.size();
                        }
                        for( int64_t i = 0; i < block.packed.rows; ++i ) {
                            const NodeRow& row = blockRows[ i ];
                            if( !inserted && row.id >= mInsertAt ) {
                                emitAppended( appended->second );
                                inserted = true;
                            }
                            bool hasEnd = ( row.flags & HAS_END ) != 0;
                            int32_t end = row.endId;
                            if( nextPatch != lastPatch && nextPatch->first == row.id ) {
                                hasEnd = true;
                                end = nextPatch->second;
                                ++nextPatch;
                            }
                            emit( view, row, hasEnd, end, shift );
                        }
                        if( nextPatch != lastPatch ) {
                            fail( "an end id patch did not find its row" );
                        }
                    }
                }
                if( !inserted ) {
                    emitAppended( appended->second );
                }
            }
        }
        if( batch.rows() > 0 ) {
            writeBatch( *writer, batch.finish() );
        }
        check( writer->Close(), "close node file" );
        check( out->Close(), "close node file stream" );
        return rows;
    }

    //! The lookup file: elements with children, by id.
    void writeLookupFile( const fs::path& aPath, const std::vector<std::shared_ptr<arrow::io::ReadableFile> >& aFiles ) {
        PackedReader reader( aFiles );
        std::vector<uint32_t> appendedContainers;
        RowView appendedView;
        if( mAppended ) {
            appendedView.rows = mAppended->mRows.data();
            appendedView.arena = mAppended->mArena.data();
            for( uint32_t i = 0; i < mAppended->mRows.size(); ++i ) {
                if( mAppended->mRows[ i ].flags & IS_CONTAINER ) {
                    appendedContainers.push_back( i );
                }
            }
        }
        std::shared_ptr<arrow::io::FileOutputStream> out = unwrap(
            arrow::io::FileOutputStream::Open( pathUtf8( aPath ) ), "open lookup file" );
        std::unique_ptr<parquet::arrow::FileWriter> writer = unwrap( parquet::arrow::FileWriter::Open(
            *mLookupSchema, heapPool(), out, parquetProperties( *mLookupSchema, LOOKUP_ROW_GROUP_ROWS ),
            arrowProperties() ), "lookup file writer" );
        LookupBatchBuilder batch( mLookupSchema, mTags, LOOKUP_ROW_GROUP_ROWS );
        const IdShift shift{ mInsertAt, mInsertCount, mBuilder.mWorldId };
        const IdShift none;
        const auto add = [ & ]( const RowView& aView, const NodeRow& aRow, const IdShift& aShift ) {
            batch.add( aView, aRow, aShift );
            if( batch.rows() == LOOKUP_ROW_GROUP_ROWS ) {
                writeBatch( *writer, batch.finish() );
            }
        };
        bool inserted = appendedContainers.empty();
        for( const PackedRows& piece : mLookupPieces ) {
            const RowView view = reader.read( piece );
            for( int64_t k = 0; k < piece.rows; ++k ) {
                const NodeRow& row = view.rows[ k ];
                if( !inserted && row.id >= mInsertAt ) {
                    for( uint32_t i : appendedContainers ) {
                        add( appendedView, mAppended->mRows[ i ], none );
                    }
                    inserted = true;
                }
                add( view, row, shift );
            }
        }
        if( !inserted ) {
            for( uint32_t i : appendedContainers ) {
                add( appendedView, mAppended->mRows[ i ], none );
            }
        }
        if( batch.rows() > 0 ) {
            writeBatch( *writer, batch.finish() );
        }
        check( writer->Close(), "close lookup file" );
        check( out->Close(), "close lookup file stream" );
    }

    std::ostream& mLog;
    fs::path mStore;
    std::string mDocument;
    NameTable mTags;
    NameTable mRegions;
    NodeBuilder mBuilder;
    std::unique_ptr<NodeBuilder> mAppended;
    XmlTokenizer mTokenizer;
    std::shared_ptr<arrow::Schema> mNodeSchema;
    std::shared_ptr<arrow::Schema> mLookupSchema;
    std::vector<Block> mBlocks;
    std::vector<PackedRows> mLookupPieces;
    std::vector<uint32_t> mOrder;
    std::vector<uint32_t> mContainers;
    std::unique_ptr<arrow::util::Codec> mSpillCodec;
    std::vector<NodeRow> mPackRows;
    std::string mPackArena;
    static const size_t REBASE_SLOTS = 4096;
    std::vector<uint64_t> mRebaseKeys;
    std::vector<uint32_t> mRebaseOffsets;
    std::vector<uint8_t> mPackRaw;
    std::vector<uint8_t> mPackOut;
    int mSegments = 0;
    int64_t mNodeRows = 0;
    int32_t mInsertAt = 0;
    int32_t mInsertCount = 0;
    fs::path mWorkDir;
    fs::path mFinalDir;
    std::string mFolderName;
    std::atomic<bool> mFailed{ false };
    bool mFinished = false;
    bool mClosed = false;
    std::chrono::steady_clock::time_point mStarted;
    std::string mStartedUtc;
    double mParseSeconds = 0.0;
    double mSpillSeconds = 0.0;
    uintmax_t mSpillBytes = 0;
    uintmax_t mSpillRawBytes = 0;
    // The parsing thread and its input.
    std::thread mParser;
    std::mutex mQueueMutex;
    std::condition_variable mQueueChanged;
    std::deque<std::string> mQueue;
    size_t mQueuedBytes = 0;
    bool mInputDone = false;
    bool mParserDone = false;
    std::string mParserError;
    std::string mStaging;
};

// ---------------------------------------------------------------------------
// XMLDBParquetSink
// ---------------------------------------------------------------------------

/*!
 * \brief Constructor.
 * \param aStoreLocation The store folder (it is created if needed).
 * \param aDocumentName The document name BaseX would use for this run.
 * \param aLog Where progress and errors are reported.
 */
XMLDBParquetSink::XMLDBParquetSink( const std::string& aStoreLocation,
                                    const std::string& aDocumentName,
                                    std::ostream& aLog )
: mWriter( std::make_shared<Writer>( aStoreLocation, aDocumentName, aLog ) )
{
}

/*!
 * \brief Receive XML as it is generated.
 * \return Always aLength: an error drops the data but never stops the model.
 */
std::streamsize XMLDBParquetSink::write( const char* aData, std::streamsize aLength ) {
    if( aLength > 0 ) {
        mWriter->write( aData, static_cast<size_t>( aLength ) );
    }
    return aLength;
}

/*!
 * \brief Read the rest of the stream and spill the last rows; call after the
 *        stream is closed.
 * \return Whether the XML was read without error.
 */
bool XMLDBParquetSink::finish() {
    return mWriter->finish();
}

/*!
 * \brief Add XML after the last region of the world, as the BaseX writer's
 *        appendData does with the location /scenario/world/region[last()].
 * \return Whether the data was accepted.
 */
bool XMLDBParquetSink::appendData( const std::string& aData ) {
    return mWriter->appendData( aData );
}

/*!
 * \brief Write the Parquet files and JSON descriptions and publish the scenario
 *        folder in the store.
 * \return Whether the scenario was published.
 */
bool XMLDBParquetSink::finalizeAndClose() {
    return mWriter->finalizeAndClose();
}

#endif // __HAVE_PARQUETDB__
