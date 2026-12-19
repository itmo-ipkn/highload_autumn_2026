#!/usr/bin/env bash

check_fsck() {
  awk -v replicas="$1" '
    function expect(label, want, got) {
      if (got == "" || got != want) {
        printf "%s: expected %s, got %s\n", label, want, (got == "" ? "<missing>" : got)
        failed = 1
      }
    }
    /^[0-9]+\. BP-/ {
      blocks++
      live = ""
      for (i = 1; i <= NF; i++)
        if ($i ~ /^Live_repl=/) live = substr($i, 11)
      expect("block " $1 " Live_repl", replicas, live)
    }
    /Total blocks \(validated\):/ { validated = $4 }
    /Under-replicated blocks:/ { under = $3 }
    /Missing blocks:/ { missing = $3 }
    END {
      if (!blocks) { print "block records: expected at least 1, got 0"; failed = 1 }
      expect("validated blocks", blocks + 0, validated)
      expect("under-replicated blocks", replicas == 3 ? 0 : blocks, under)
      expect("missing blocks", 0, missing)
      exit failed
    }' "$2" >&2
}

check_combiner() {
  local ci=$1 co=$2 reduced=$3 mapped=$4
  if ! (( ci > 0 && co > 0 && reduced < mapped )); then
    echo "Эффект combiner не подтверждён: ожидались положительные combine input/output и reduce input < map output; получено $ci/$co и $reduced/$mapped" >&2
    return 1
  fi
}
