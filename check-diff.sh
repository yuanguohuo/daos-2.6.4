#!/bin/bash

echo "all changes"
git diff a3659366c8cb86bc2706d7e67b648d2f497c93c8 ':!.gitignore' ':!ccls-linux' ':!ccls-macos' ':!check-diff.sh' ':!*/SConscript' ':!notes/*' \
    | grep ^[+-]                            \
    | egrep -v '^\+[[:space:]]*#'           \
    | egrep -v '^\+[[:space:]]*\/\/'        \
    | egrep -v '^\+$'                       \
    | egrep -v '^\-\-\- a/src'              \
    | egrep -v '^\+\+\+ b/src'              \
    | egrep -v '^\-\-\- a/site_scons'       \
    | egrep -v '^\+\+\+ b/site_scons'

echo "new changes"
git diff \
    | grep ^[+-]                            \
    | egrep -v '^\+[[:space:]]*#'           \
    | egrep -v '^\+[[:space:]]*\/\/'        \
    | egrep -v '^\-[[:space:]]*\/\/'        \
    | egrep -v '^\+$'                       \
    | egrep -v '^\-\-\- a/src'              \
    | egrep -v '^\+\+\+ b/src'              \
    | egrep -v '^\-\-\- a/site_scons'       \
    | egrep -v '^\+\+\+ b/site_scons'
