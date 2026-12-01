import sys

#id, timestamp, channel name, value
LINES = [
b"1,1009843200000,channel_41,922337203.6854775807",     #ok: largest value that fits int64 after scaling
b"2,1009843230000,channel_41,-922337203.6854775807",    #ok: smallest value that fits
b"3,1009843260000,channel_41,0.25",                     #ok
b"4,1009843290000,channel_41,-112.23",                  #ok
b"5,1009843320000,channel_41,0.1234567891",             #ok: 10 fraction digits
b"abc,xyz,channel 41,1.0",                              #ok: id, timestamp and channel are not checked
b"7,1009843380000,channel_41,3.0\r",                    #ok: one trailing carriage return is removed
b"8,1009843410000,channel_41,",                         #error: empty value
b"9,1009843440000,channel_41,nan",                      #error: nan
b"10,1009843470000,channel_41,-INF",                    #error: infinity
b"11,1009843500000,channel_41,-1.5e2",                  #error: exponent
b"12,1009843530000,channel_41,0.12345678901",           #error: 11 fraction digits
b"13,1009843560000,channel_41,922337203.6854775808",    #error: above int64 after scaling
b"14,1009843590000,channel_41",                         #error: 3 fields
b"15,1009843620000,channel_41,1.0,x",                   #error: 5 fields
b"16,1009843650000,channel_41, 1.0",                    #error: space
b"17,1009843680000,channel_41,+1.0",                    #error: plus sign
b"18,1009843710000,channel_41,.5",                      #error: no leading digit
b"19,1009843740000,channel_41,5.",                      #error: no digit after the dot
b"20,1009843770000,channel_41,1_000",                   #error: underscore
b"",                                                    #error: blank line
b"22,1009843830000,channel_41,3.0\r\r",                 #error: only one carriage return is removed
b"23,1009843860000,channel_41,-",                       #error: sign without digits
b"24,1009843890000,channel_41,4.0",                     #ok: last line, no trailing newline
]

out = sys.argv[1] if len(sys.argv) > 1 else "test.csv"
with open(out, "wb") as f:
    f.write(b"\n".join(LINES))
