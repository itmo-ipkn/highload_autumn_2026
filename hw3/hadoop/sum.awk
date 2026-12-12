BEGIN { FS = "\t" }

function flush() {
    if (key != "") printf "%s\t%.0f\t%.0f\n", key, count, cents
}

$1 != key {
    flush()
    key = $1
    count = cents = 0
}
{
    count += $2
    cents += $3
}
END { flush() }
