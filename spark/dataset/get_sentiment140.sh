#!/usr/bin/env bash
# Sentiment140 (Go, Bhayani, Huang - Stanford 2009)
#   training.1600000.processed.noemoticon.csv.gz  1.6M tweets, labels from emoticons (noisy)  - in the repo
#   testdata.manual.2009.06.14.csv                498 tweets labelled by hand (359 pos/neg)   - downloaded here
# Downloads the official zip only if one of the two files is missing.
set -euo pipefail
cd "$(dirname "$0")"
if [ ! -f training.1600000.processed.noemoticon.csv.gz ] || [ ! -f testdata.manual.2009.06.14.csv ]; then
  curl -L -o sentiment140.zip https://cs.stanford.edu/people/alecmgo/trainingandtestdata.zip
  unzip -o sentiment140.zip testdata.manual.2009.06.14.csv
  [ -f training.1600000.processed.noemoticon.csv.gz ] || { unzip -o sentiment140.zip training.1600000.processed.noemoticon.csv; gzip -f training.1600000.processed.noemoticon.csv; }
  rm sentiment140.zip
fi
ls -la training.1600000.processed.noemoticon.csv.gz testdata.manual.2009.06.14.csv
