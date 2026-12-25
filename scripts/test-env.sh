# Settings for building and running the tests. Use it with `. scripts/test-env.sh`.
#
# Tests throw their databases away, so SQLite needn't wait until the disk has
# written each commit. That wait took more than half of the suite's time. The flags
# change what SQLite does when nobody sets `PRAGMA synchronous`, and only in this
# build: the program that people get is never built with them.
#
# The first flag is the one that .cargo/config.toml sets for every build. A value
# from the environment replaces that one, so it's repeated here.
export LIBSQLITE3_FLAGS="-DSQLITE_DEFAULT_MEMSTATUS=0 -DSQLITE_DEFAULT_SYNCHRONOUS=0 -DSQLITE_DEFAULT_WAL_SYNCHRONOUS=0"
