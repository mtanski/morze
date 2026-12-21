#!/bin/bash
# fio-read-ceiling.sh -- device read ceiling for the cold read store.
# READS ONLY: readonly=1, direct=1. No writes ever touch the image.
# usage: fio-read-ceiling.sh <file> <bs> <iodepth> <seconds> [seq|rand] [engine]
set -euo pipefail
F=${1:?file}; BS=${2:?bs}; QD=${3:?iodepth}; T=${4:?seconds}
PAT=${5:-seq}; ENG=${6:-io_uring}
RW=read
[ "$PAT" = rand ] && RW=randread
exec fio --name="rd-$PAT-$BS-q$QD" --filename="$F" --readonly --direct=1 \
    --ioengine="$ENG" --rw="$RW" --bs="$BS" --iodepth="$QD" \
    --runtime="$T" --time_based=1 --size=8GiB \
    --group_reporting=1 --output-format=normal \
    --norandommap=1 --randrepeat=0
