#!/bin/bash
fetch() { echo "$1→$2 $(curl -s "http://localhost:8081/rates?from=$1&to=$2")"; }
export -f fetch

xargs -P5 -L1 bash -c 'fetch "$1" "$2"' _ <<'EOF' | sort
USD JPY
USD EUR
USD GBP
USD AUD
USD CAD
USD CHF
USD NZD
USD SGD
JPY EUR
JPY GBP
JPY AUD
JPY CAD
JPY CHF
JPY NZD
JPY SGD
EUR GBP
EUR AUD
EUR CAD
EUR CHF
EUR NZD
EUR SGD
GBP AUD
GBP CAD
GBP CHF
GBP NZD
GBP SGD
AUD CAD
AUD CHF
AUD NZD
AUD SGD
EOF
