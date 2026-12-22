q() { grep -vE '^warning|^ +[|=]|^$|^help:|^note:|^   Compiling'; }
echo == build; cargo test -q -p glidefs --features test-utils,ublk --lib --no-run 2>&1 | q | grep -A14 '^error' | head -60
echo == kernels; cargo test -q -p glidefs-kernels 2>&1 | q | grep -E 'test result: F|^error|FAILED|panicked' | head -30; echo kernels-rc=${PIPESTATUS[0]}
echo == glidefs lib ublk; cargo test -q -p glidefs --features test-utils,ublk --lib 2>&1 | q | grep -E 'test result|^error|FAILED|panicked|^    [a-z]' | tail -30
echo == clippy; cargo clippy -p glidefs --features test-utils,ublk --lib --tests 2>&1 | grep -E -A10 '^error|^warning' | grep -B10 -E 'src/(block/(ublk|router|api)|handoff/coordinator)' | head -60
