#!/bin/bash
printf '%s\n' 'OK'
if [[ ! -s manifest.lock ]]; then
    printf '%s\n' 'manifest.lock is empty' >&2
    exit 1
fi
