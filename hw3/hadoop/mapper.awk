BEGIN { FS = "," }
{
    sub(/\r$/, "")
    if (NF != 5 || $1 !~ /^[0-9]+$/ || $2 !~ /^[0-9]+$/ ||
        $3 !~ /^(view|click|add_to_cart|purchase|refund)$/ ||
        $4 !~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]Z$/ ||
        $5 !~ /^-?[0-9]+[.][0-9][0-9]$/) {
        print "reporter:counter:HW3,Bad rows,1" > "/dev/stderr"
        next
    }
    # Remove the decimal point to sum integer cents throughout MapReduce.
    gsub(/[.]/, "", $5)
    printf "%s\t1\t%.0f\n", $3, $5 + 0
}
