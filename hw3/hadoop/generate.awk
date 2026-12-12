BEGIN {
    split("view click add_to_cart purchase refund", types)
    for (i = 1; i <= 4200000; i++) {
        type = types[(i - 1) % 5 + 1]
        cents = (i * 37) % 100000
        printf "%010d,%06d,%s,2026-11-27T%02d:%02d:%02dZ,%06d.%02d\n", \
            i, (i - 1) % 100000 + 1, type, i % 24, i % 60, int(i / 60) % 60, \
            int(cents / 100), cents % 100
    }
    print "broken"
    print "4200001,1,purchase,2026-11-27T00:00:00Z,invalid"
    print "4200002,2,unknown,2026-11-27T00:00:00Z,1.00"
}
