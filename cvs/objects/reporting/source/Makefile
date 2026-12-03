#------------------------------------------------------------------------
# Makefile for objects/reporting
# William.Gustafson@pnl.gov; 5-Sep-2008
#------------------------------------------------------------------------

#PATHOFFSET = path to objects directory
PATHOFFSET = ../..
include ${PATHOFFSET}/build/linux/configure.gcam

SRCS = $(wildcard *.cpp)
OBJS = $(SRCS:.cpp=.o)

reporting_dir: ${OBJS}

# The Parquet writer uses C++20, as in the Windows project.
xml_db_parquet_sink.o: CXXSTD = c++20

-include $(DEPS)

clean:
	rm *.o *.d
