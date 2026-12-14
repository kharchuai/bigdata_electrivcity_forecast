#!/usr/bin/env bash
set -euo pipefail

case "${1-}" in
  namenode)
    name_dir=/hadoop/dfs/name
    mkdir -p "$name_dir"
    if [[ ! -f "$name_dir/current/VERSION" ]]; then
      if [[ -n "$(find "$name_dir" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
        echo 'NameNode storage is nonempty and lacks a VERSION file. Refusing to format it.' >&2
        exit 1
      fi
      hdfs namenode -format -nonInteractive
    fi
    exec hdfs "$@"
    ;;
  datanode)
    exec hdfs "$@"
    ;;
  *) exec "$@" ;;
esac
