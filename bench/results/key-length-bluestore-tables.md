# Tables of the run of 2026-12-29 (#202), as bench/key-length/sum.py makes them from key-length-bluestore.txt

## nvosd next to BlueStore

Where nvosd is worse, with the ranges of the turns apart (fewer requests a second first, then what is higher):

| | Key | Memory | | nvosd | BlueStore | |
|---|---|---|---|---|---|---|
| Omap keys, values of 100 bytes, 100000 entries | 512, begin alike | 64 MiB for metadata | index, MiB | 36.7 | 9.21 | +298% |
| Omap keys, values of 100 bytes, 100000 entries | 16 | 64 MiB for metadata | index, MiB | 33.3 | 9.01 | +269% |
| Omap keys, values of 100 bytes, 5000 entries | 512, begin alike | 64 MiB for metadata | index, MiB | 1.90 | 0.52 | +263% |
| Omap keys, values of 100 bytes, 100000 entries | 128, begin alike | 64 MiB for metadata | index, MiB | 33.0 | 9.12 | +261% |
| Omap keys, values of 100 bytes, 100000 entries | 16 | 4 GiB in all | index, MiB | 31.7 | 9.02 | +251% |
| Omap keys, values of 100 bytes, 5000 entries | 128, begin alike | 64 MiB for metadata | index, MiB | 1.81 | 0.52 | +249% |
| Object names, values of 1048576 bytes, 400 entries | 16 | 64 MiB for metadata | index, MiB | 0.71 | 0.21 | +246% |
| Omap keys, values of 100 bytes, 5000 entries | 16 | 64 MiB for metadata | index, MiB | 1.67 | 0.51 | +227% |
| Object names, values of 1048576 bytes, 400 entries | 128 | 64 MiB for metadata | index, MiB | 0.80 | 0.35 | +130% |
| Omap keys, values of 100 bytes, 100000 entries | 128, differ | 64 MiB for metadata | index, MiB | 43.6 | 20.0 | +118% |
| Object names, values of 100 bytes, 100000 entries | 512 | 64 MiB for metadata | index, MiB | 167 | 77.5 | +116% |
| Omap keys, values of 100 bytes, 5000 entries | 128, differ | 64 MiB for metadata | index, MiB | 2.23 | 1.06 | +111% |
| Object names, values of 100 bytes, 100000 entries | 512 | 4 GiB in all | index, MiB | 144 | 71.5 | +102% |
| Object names, values of 100 bytes, 100000 entries | 16 | 64 MiB for metadata | memory of the OSD, MiB | 606 | 309 | +96% |
| Object names, values of 100 bytes, 100000 entries | 128 | 64 MiB for metadata | memory of the OSD, MiB | 629 | 333 | +89% |
| Omap keys, values of 100 bytes, 100000 entries | 512, differ | 64 MiB for metadata | index, MiB | 99.6 | 55.6 | +79% |
| Omap keys, values of 100 bytes, 5000 entries | 16 | 64 MiB for metadata | written again, 16: p99, us | 1703 | 953 | +79% |
| Omap keys, values of 100 bytes, 100000 entries | 512, differ | 4 GiB in all | new, 16 at once: p99, us | 1670 | 940 | +78% |
| Omap keys, values of 100 bytes, 100000 entries | 512, differ | 64 MiB for metadata | written to the drive for each write, KiB | 5.50 | 3.12 | +77% |
| Object names, values of 100 bytes, 100000 entries | 512 | 64 MiB for metadata | memory of the OSD, MiB | 714 | 408 | +75% |
| Object names, values of 100 bytes, 5000 entries | 128 | 64 MiB for metadata | written again, 16: p99, us | 2030 | 1214 | +67% |
| Object names, values of 100 bytes, 100000 entries | 16 | 4 GiB in all | written again, 16: p99, us | 2242 | 1346 | +67% |
| Object names, values of 4096 bytes, 2000 entries | 16 | 64 MiB for metadata | written again, 16: p99, us | 2121 | 1278 | +66% |
| Omap keys, values of 100 bytes, 5000 entries | 512, begin alike | 64 MiB for metadata | written again, 16: p99, us | 1483 | 900 | +65% |
| Omap keys, values of 100 bytes, 100000 entries | 512, begin alike | 64 MiB for metadata | new, 16 at once: p99, us | 1578 | 972 | +62% |
| Object names, values of 100 bytes, 5000 entries | 16 | 64 MiB for metadata | written again, 16: p99, us | 2222 | 1404 | +58% |
| Object names, values of 4096 bytes, 2000 entries | 128 | 64 MiB for metadata | written again, 16: p99, us | 2226 | 1414 | +57% |
| Object names, values of 1048576 bytes, 400 entries | 512 | 64 MiB for metadata | read, 16: p50, us | 1579 | 1012 | +56% |
| Omap keys, values of 100 bytes, 100000 entries | 512, differ | 4 GiB in all | written again, 16: p99, us | 1336 | 866 | +54% |
| Omap keys, values of 100 bytes, 100000 entries | 512, differ | 4 GiB in all | index, MiB | 85.2 | 56.6 | +51% |
| Object names, values of 4096 bytes, 2000 entries | 16 | 64 MiB for metadata | index, MiB | 0.68 | 0.46 | +49% |
| Omap keys, values of 100 bytes, 5000 entries | 512, differ | 64 MiB for metadata | index, MiB | 4.35 | 2.93 | +49% |
| Object names, values of 100 bytes, 5000 entries | 16 | 64 MiB for metadata | index, MiB | 1.59 | 1.07 | +48% |
| Object names, values of 100 bytes, 100000 entries | 16 | 64 MiB for metadata | index, MiB | 30.7 | 20.8 | +47% |
| Omap keys, values of 100 bytes, 100000 entries | 512, differ | 64 MiB for metadata | written again, 16: p99, us | 1557 | 1062 | +47% |
| Object names, values of 100 bytes, 100000 entries | 16 | 64 MiB for metadata | the most memory it had, MiB | 632 | 432 | +46% |
| Omap keys, values of 100 bytes, 100000 entries | 512, begin alike | 64 MiB for metadata | written again, 16: p99, us | 1484 | 1015 | +46% |
| Object names, values of 100 bytes, 100000 entries | 128 | 64 MiB for metadata | written again, 16: p99, us | 2306 | 1586 | +45% |
| Object names, values of 100 bytes, 100000 entries | 16 | 4 GiB in all | index, MiB | 30.2 | 20.9 | +45% |
| Object names, values of 100 bytes, 100000 entries | 128 | 64 MiB for metadata | the most memory it had, MiB | 660 | 460 | +43% |
| Object names, values of 4096 bytes, 2000 entries | 512 | 64 MiB for metadata | written again, 16: p99, us | 1954 | 1425 | +37% |
| Object names, values of 100 bytes, 100000 entries | 512 | 64 MiB for metadata | the most memory it had, MiB | 755 | 551 | +37% |
| Omap keys, values of 100 bytes, 100000 entries | 128, differ | 64 MiB for metadata | written to the drive for each write, KiB | 3.67 | 2.69 | +36% |
| Omap keys, values of 100 bytes, 100000 entries | 512, differ | 64 MiB for metadata | new, 16 at once: p99, us | 1661 | 1249 | +33% |
| Omap keys, values of 100 bytes, 100000 entries | 128, differ | 64 MiB for metadata | written again, 16: p99, us | 1428 | 1076 | +33% |
| Omap keys, values of 100 bytes, 100000 entries | 16 | 4 GiB in all | new, 16 at once: p99, us | 1574 | 1186 | +33% |
| Omap keys, values of 100 bytes, 100000 entries | 16 | 64 MiB for metadata | new, 16 at once: p99, us | 1553 | 1183 | +31% |
| Omap keys, values of 100 bytes, 100000 entries | 512, differ | 4 GiB in all | written to the drive for each write, KiB | 3.95 | 3.04 | +30% |
| Object names, values of 100 bytes, 100000 entries | 128 | 64 MiB for metadata | index, MiB | 57.4 | 44.7 | +28% |
| Object names, values of 1048576 bytes, 400 entries | 512 | 64 MiB for metadata | index, MiB | 1.18 | 0.93 | +27% |
| Object names, values of 1048576 bytes, 400 entries | 128 | 64 MiB for metadata | read, 16: p50, us | 1526 | 1197 | +27% |
| Object names, values of 1048576 bytes, 400 entries | 16 | 64 MiB for metadata | read, 16: p50, us | 1505 | 1200 | +25% |
| Object names, values of 4096 bytes, 2000 entries | 128 | 64 MiB for metadata | index, MiB | 1.14 | 0.92 | +24% |
| Object names, values of 100 bytes, 5000 entries | 128 | 64 MiB for metadata | index, MiB | 2.75 | 2.23 | +23% |
| Omap keys, values of 100 bytes, 100000 entries | 512, begin alike | 64 MiB for metadata | written to the drive for each write, KiB | 3.70 | 3.01 | +23% |
| Object names, values of 4096 bytes, 2000 entries | 512 | 64 MiB for metadata | index, MiB | 2.96 | 2.48 | +19% |
| Object names, values of 100 bytes, 5000 entries | 512 | 64 MiB for metadata | index, MiB | 7.30 | 6.15 | +19% |
| Omap keys, values of 100 bytes, 100000 entries | 128, begin alike | 64 MiB for metadata | written to the drive for each write, KiB | 3.08 | 2.66 | +16% |
| Omap keys, values of 100 bytes, 100000 entries | 16 | 64 MiB for metadata | written to the drive for each write, KiB | 2.98 | 2.59 | +15% |
| Object names, values of 4096 bytes, 2000 entries | 512 | 64 MiB for metadata | written to the drive for each write, KiB | 8.89 | 7.91 | +12% |
| Object names, values of 4096 bytes, 2000 entries | 128 | 64 MiB for metadata | written to the drive for each write, KiB | 7.18 | 6.79 | +6% |
| Omap keys, values of 100 bytes, 100000 entries | 16 | 4 GiB in all | written to the drive for each write, KiB | 2.68 | 2.60 | +3% |
| Object names, values of 100 bytes, 100000 entries | 512 | 64 MiB for metadata | written to the drive for each write, KiB | 12.5 | 12.2 | +2% |

In each cell: nvosd, then BlueStore, medians; and how much more or less nvosd has.

### Object names, values of 100 bytes, 5000 entries, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 30523 / 10548 +189% | 30485 / 10593 +188% | 27060 / 10611 +155% |
| new, 16 at once: p50, us | 484 / 1447 -67% | 508 / 1418 -64% | 560 / 1434 -61% |
| new, 16 at once: p99, us | 1767 / 3204 ~ | 1612 / 3421 ~ | 1676 / 3386 -51% |
| written again, 1: a second | 9010 / 5729 +57% | 8902 / 5382 +65% | 8590 / 6162 +39% |
| written again, 1: p50, us | 111 / 169 -34% | 112 / 166 -33% | 115 / 163 -30% |
| written again, 1: p99, us | 130 / 256 -49% | 133 / 801 -83% | 138 / 227 -39% |
| written again, 16: a second | 30740 / 20349 +51% | 30886 / 20727 +49% | 30148 / 19890 +52% |
| written again, 16: p50, us | 461 / 755 -39% | 465 / 758 -39% | 486 / 789 -38% |
| written again, 16: p99, us | 2222 / 1404 +58% | 2030 / 1214 +67% | 1993 / 1274 ~ |
| read, 1: a second | 36872 / 24366 +51% | 35881 / 24337 +47% | 35188 / 23370 +51% |
| read, 1: p50, us | 26.7 / 39.8 -33% | 27.1 / 39.9 -32% | 28.0 / 41.5 -33% |
| read, 1: p99, us | 32.9 / 60.0 -45% | 35.6 / 59.1 -40% | 34.4 / 61.6 -44% |
| read, 16: a second | 193513 / 88858 +118% | 196395 / 88235 +123% | 193705 / 87741 +121% |
| read, 16: p50, us | 80.1 / 160 -50% | 76.0 / 162 -53% | 77.2 / 163 -53% |
| read, 16: p99, us | 161 / 462 -65% | 161 / 459 -65% | 160 / 487 -67% |
| read after a restart, 1: a second | 11520 / 8434 +37% | 10985 / 7696 +43% | 9505 / 7467 +27% |
| read after a restart, 1: p50, us | 84.4 / 111 -24% | 86.0 / 119 -27% | 89.0 / 120 -26% |
| read after a restart, 1: p99, us | 143 / 187 -24% | 148 / 217 -32% | 154 / 205 -25% |
| read after a restart, 16: a second | 91550 / 36691 +150% | 93421 / 36252 +158% | 85102 / 33995 +150% |
| read after a restart, 16: p50, us | 174 / 408 -57% | 167 / 410 -59% | 185 / 428 -57% |
| read after a restart, 16: p99, us | 294 / 950 -69% | 283 / 1032 -73% | 307 / 1079 -72% |
| index, MiB | 1.59 / 1.07 +48% | 2.75 / 2.23 +23% | 7.30 / 6.15 +19% |
| written to the drive for each write, KiB | 6.59 / 10.4 -37% | 7.23 / 10.8 -33% | 9.23 / 11.9 -23% |
| memory of the OSD, MiB | 72.1 / 112 -36% | 77.2 / 118 -35% | 86.8 / 142 -39% |
| the most memory it had, MiB | 114 / 263 -57% | 119 / 284 -58% | 149 / 345 -57% |

### Object names, values of 100 bytes, 100000 entries, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 27387 / 10672 +157% | 25466 / 10238 +149% | 19548 / 10213 +91% |
| new, 16 at once: p50, us | 536 / 1413 -62% | 577 / 1499 -62% | 754 / 1496 -50% |
| new, 16 at once: p99, us | 2198 / 3150 -30% | 2080 / 3219 -35% | 2345 / 3215 -27% |
| written again, 1: a second | 8752 / 4712 +86% | 9004 / 4323 +108% | 6515 / 4490 +45% |
| written again, 1: p50, us | 111 / 193 -42% | 109 / 208 -48% | 160 / 214 -25% |
| written again, 1: p99, us | 140 / 1212 -88% | 139 / 1241 -89% | 292 / 324 ~ |
| written again, 16: a second | 29554 / 17048 +73% | 24280 / 16705 +45% | 20265 / 15413 +31% |
| written again, 16: p50, us | 488 / 916 -47% | 590 / 941 -37% | 723 / 1012 -29% |
| written again, 16: p99, us | 2088 / 1596 ~ | 2306 / 1586 +45% | 2552 / 1848 ~ |
| read, 1: a second | 33966 / 7532 +351% | 34345 / 6980 +392% | 16640 / 6445 +158% |
| read, 1: p50, us | 28.8 / 154 -81% | 28.8 / 157 -82% | 36.0 / 163 -78% |
| read, 1: p99, us | 35.8 / 201 -82% | 34.8 / 211 -84% | 102 / 215 -52% |
| read, 16: a second | 156617 / 34163 +358% | 145606 / 33732 +332% | 74720 / 31916 +134% |
| read, 16: p50, us | 97.5 / 434 -78% | 102 / 445 -77% | 207 / 476 -56% |
| read, 16: p99, us | 209 / 1183 -82% | 231 / 1145 -80% | 412 / 1086 -62% |
| read after a restart, 1: a second | 9682 / 5576 +74% | 8442 / 4795 +76% | 7361 / 5637 +31% |
| read after a restart, 1: p50, us | 88.0 / 164 -46% | 132 / 186 -29% | 139 / 170 -18% |
| read after a restart, 1: p99, us | 155 / 503 -69% | 160 / 1095 -85% | 192 / 236 -19% |
| read after a restart, 16: a second | 83496 / 33068 +152% | 80897 / 30859 +162% | 55101 / 28557 +93% |
| read after a restart, 16: p50, us | 190 / 452 -58% | 194 / 480 -60% | 275 / 510 -46% |
| read after a restart, 16: p99, us | 331 / 1060 -69% | 362 / 1181 -69% | 529 / 1317 -60% |
| index, MiB | 30.7 / 20.8 +47% | 57.4 / 44.7 +28% | 167 / 77.5 +116% |
| written to the drive for each write, KiB | 7.51 / 10.7 -30% | 9.37 / 11.0 -15% | 12.5 / 12.2 +2% |
| memory of the OSD, MiB | 606 / 309 +96% | 629 / 333 +89% | 714 / 408 +75% |
| the most memory it had, MiB | 632 / 432 +46% | 660 / 460 +43% | 755 / 551 +37% |

### Object names, values of 4096 bytes, 2000 entries, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 31902 / 11750 +172% | 27101 / 11556 +135% | 29242 / 11283 +159% |
| new, 16 at once: p50, us | 472 / 1314 -64% | 520 / 1324 -61% | 534 / 1368 -61% |
| new, 16 at once: p99, us | 1750 / 2556 -32% | 2346 / 2682 ~ | 1013 / 2698 -62% |
| written again, 1: a second | 8695 / 6534 +33% | 8760 / 5649 +55% | 8651 / 5918 +46% |
| written again, 1: p50, us | 112 / 143 -21% | 113 / 155 -27% | 116 / 161 -28% |
| written again, 1: p99, us | 141 / 214 -34% | 137 / 801 -83% | 136 / 232 -41% |
| written again, 16: a second | 30157 / 20226 +49% | 30327 / 19276 +57% | 31724 / 18940 +67% |
| written again, 16: p50, us | 483 / 771 -37% | 464 / 809 -43% | 462 / 819 -44% |
| written again, 16: p99, us | 2121 / 1278 +66% | 2226 / 1414 +57% | 1954 / 1425 +37% |
| read, 1: a second | 36099 / 23433 +54% | 35732 / 21446 +67% | 33536 / 23940 +40% |
| read, 1: p50, us | 27.2 / 39.8 -32% | 27.6 / 43.0 -36% | 28.8 / 40.3 -29% |
| read, 1: p99, us | 33.0 / 61.8 -47% | 33.2 / 69.3 -52% | 38.9 / 58.7 -34% |
| read, 16: a second | 189090 / 96141 +97% | 184406 / 92915 +98% | 186684 / 94026 +99% |
| read, 16: p50, us | 82.3 / 149 -45% | 84.2 / 156 -46% | 81.9 / 152 -46% |
| read, 16: p99, us | 164 / 410 -60% | 171 / 416 -59% | 163 / 412 -60% |
| read after a restart, 1: a second | 11485 / 8706 +32% | 11038 / 8681 +27% | 9476 / 7539 +26% |
| read after a restart, 1: p50, us | 85.3 / 111 -23% | 86.5 / 112 -23% | 90.5 / 127 -29% |
| read after a restart, 1: p99, us | 141 / 151 -7% | 151 / 155 ~ | 161 / 199 -19% |
| read after a restart, 16: a second | 87526 / 35091 +149% | 84746 / 35672 +138% | 83973 / 30876 +172% |
| read after a restart, 16: p50, us | 178 / 413 -57% | 185 / 413 -55% | 185 / 473 -61% |
| read after a restart, 16: p99, us | 296 / 1209 -76% | 297 / 996 -70% | 330 / 1120 -71% |
| index, MiB | 0.68 / 0.46 +49% | 1.14 / 0.92 +24% | 2.96 / 2.48 +19% |
| written to the drive for each write, KiB | 6.55 / 6.49 ~ | 7.18 / 6.79 +6% | 8.89 / 7.91 +12% |
| memory of the OSD, MiB | 52.1 / 94.8 -45% | 53.1 / 90.0 -41% | 59.7 / 103 -42% |
| the most memory it had, MiB | 103 / 145 -29% | 109 / 156 -30% | 140 / 210 -33% |

### Object names, values of 1048576 bytes, 400 entries, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 3686 / 1230 +200% | 3273 / 1259 +160% | 3294 / 1186 +178% |
| new, 16 at once: p50, us | 4276 / 11938 -64% | 4722 / 11934 -60% | 4678 / 11929 -61% |
| new, 16 at once: p99, us | 8997 / 35409 -75% | 9550 / 30161 -68% | 10547 / 37804 -72% |
| written again, 1: a second | 1940 / 1425 +36% | 1975 / 1568 +26% | 1871 / 1466 +28% |
| written again, 1: p50, us | 500 / 632 -21% | 490 / 610 -20% | 501 / 642 -22% |
| written again, 1: p99, us | 839 / 2346 ~ | 744 / 1022 -27% | 676 / 1356 ~ |
| written again, 16: a second | 3879 / 3199 +21% | 3756 / 3315 +13% | 3606 / 3202 +13% |
| written again, 16: p50, us | 4125 / 4718 ~ | 4360 / 4566 -4% | 4361 / 4768 -9% |
| written again, 16: p99, us | 7993 / 10939 -27% | 8128 / 11804 -31% | 8709 / 11434 ~ |
| read, 1: a second | 5628 / 4972 +13% | 5718 / 4376 +31% | 5715 / 4773 +20% |
| read, 1: p50, us | 166 / 191 -13% | 165 / 207 ~ | 166 / 199 -16% |
| read, 1: p99, us | 288 / 300 ~ | 222 / 483 -54% | 339 / 382 -11% |
| read, 16: a second | 10665 / 11562 ~ | 10477 / 11063 ~ | 10183 / 11013 ~ |
| read, 16: p50, us | 1505 / 1200 +25% | 1526 / 1197 +27% | 1579 / 1012 +56% |
| read, 16: p99, us | 3826 / 5104 ~ | 3826 / 4398 ~ | 3792 / 5757 -34% |
| read after a restart, 1: a second | 1261 / 1040 +21% | 1327 / 1005 +32% | 1331 / 1060 +26% |
| read after a restart, 1: p50, us | 728 / 937 -22% | 733 / 954 -23% | 734 / 936 -22% |
| read after a restart, 1: p99, us | 2761 / 1539 ~ | 1113 / 2148 ~ | 1071 / 1287 ~ |
| read after a restart, 16: a second | 3266 / 2451 +33% | 3381 / 2443 +38% | 3367 / 2448 +38% |
| read after a restart, 16: p50, us | 4676 / 5298 ~ | 4749 / 5967 -20% | 4888 / 5983 -18% |
| read after a restart, 16: p99, us | 8515 / 17826 -52% | 8025 / 15864 -49% | 8686 / 13831 -37% |
| index, MiB | 0.71 / 0.21 +246% | 0.80 / 0.35 +130% | 1.18 / 0.93 +27% |
| written to the drive for each write, KiB | 1029 / 1029 +0% | 1030 / 1029 +0% | 1034 / 1031 +0% |
| memory of the OSD, MiB | 443 / 477 -7% | 441 / 478 -8% | 444 / 477 -7% |
| the most memory it had, MiB | 446 / 481 -7% | 445 / 482 -8% | 447 / 483 -7% |

### Omap keys, values of 100 bytes, 5000 entries, 64 MiB for metadata

| | 16 | 128, begin alike | 128, differ | 512, begin alike | 512, differ |
|---|---|---|---|---|---|
| new, 16 at once: a second | 39506 / 28990 +36% | 43244 / 28615 +51% | 43198 / 27975 +54% | 44500 / 27871 +60% | 42790 / 27674 +55% |
| new, 16 at once: p50, us | 374 / 536 -30% | 360 / 546 -34% | 351 / 545 -36% | 343 / 554 -38% | 362 / 549 -34% |
| new, 16 at once: p99, us | 789 / 930 ~ | 667 / 934 ~ | 1178 / 1062 ~ | 958 / 1168 ~ | 687 / 1147 ~ |
| written again, 1: a second | 10573 / 8641 +22% | 10579 / 8876 +19% | 10412 / 8747 +19% | 10461 / 8658 +21% | 10503 / 8311 +26% |
| written again, 1: p50, us | 93.8 / 106 -12% | 94.6 / 105 -10% | 95.0 / 105 -10% | 94.9 / 107 -11% | 94.0 / 107 -12% |
| written again, 1: p99, us | 114 / 182 -37% | 118 / 165 -28% | 121 / 167 -27% | 120 / 174 -31% | 114 / 180 -37% |
| written again, 16: a second | 40747 / 28829 +41% | 40812 / 27456 +49% | 41227 / 28624 +44% | 41192 / 28361 +45% | 41334 / 26906 +54% |
| written again, 16: p50, us | 368 / 537 -31% | 372 / 555 -33% | 369 / 537 -31% | 363 / 549 -34% | 367 / 560 -34% |
| written again, 16: p99, us | 1703 / 953 +79% | 1032 / 1249 ~ | 1244 / 958 ~ | 1483 / 900 +65% | 1360 / 1730 ~ |
| read, 1: a second | 35258 / 24511 +44% | 35660 / 24597 +45% | 35254 / 23972 +47% | 35631 / 21913 +63% | 34685 / 22873 +52% |
| read, 1: p50, us | 27.4 / 38.8 -29% | 27.2 / 39.0 -30% | 27.5 / 39.5 -30% | 27.7 / 40.8 -32% | 27.9 / 40.4 -31% |
| read, 1: p99, us | 34.7 / 60.0 -42% | 37.5 / 59.3 -37% | 35.0 / 62.3 -44% | 34.3 / 67.2 -49% | 38.0 / 69.3 -45% |
| read, 16: a second | 182519 / 92319 +98% | 205442 / 90615 +127% | 183801 / 90422 +103% | 183830 / 89582 +105% | 200154 / 88813 +125% |
| read, 16: p50, us | 83.9 / 155 -46% | 74.9 / 158 -53% | 84.8 / 157 -46% | 84.7 / 158 -46% | 76.9 / 159 -52% |
| read, 16: p99, us | 170 / 426 -60% | 146 / 437 -67% | 168 / 453 -63% | 167 / 456 -63% | 150 / 442 -66% |
| read after a restart, 1: a second | 31388 / 21979 +43% | 29530 / 21948 +35% | 28192 / 18983 +49% | 29990 / 20557 +46% | 19907 / 15090 +32% |
| read after a restart, 1: p50, us | 27.3 / 41.3 -34% | 27.6 / 41.4 -33% | 27.5 / 41.8 -34% | 27.6 / 43.7 -37% | 29.9 / 47.5 -37% |
| read after a restart, 1: p99, us | 96.8 / 119 -19% | 102 / 112 ~ | 99.0 / 135 -27% | 100 / 111 -10% | 104 / 129 -19% |
| read after a restart, 16: a second | 184458 / 91479 +102% | 203386 / 89680 +127% | 187742 / 85010 +121% | 179766 / 84781 +112% | 192716 / 75232 +156% |
| read after a restart, 16: p50, us | 82.5 / 137 -40% | 73.7 / 141 -48% | 81.4 / 150 -46% | 84.4 / 169 -50% | 78.1 / 163 -52% |
| read after a restart, 16: p99, us | 164 / 526 -69% | 142 / 565 -75% | 160 / 551 -71% | 172 / 473 -64% | 162 / 796 -80% |
| index, MiB | 1.67 / 0.51 +227% | 1.81 / 0.52 +249% | 2.23 / 1.06 +111% | 1.90 / 0.52 +263% | 4.35 / 2.93 +49% |
| written to the drive for each write, KiB | 2.53 / 2.50 ~ | 2.54 / 2.66 ~ | 2.56 / 2.61 -2% | 2.72 / 2.96 -8% | 2.84 / 2.98 -5% |
| memory of the OSD, MiB | 47.4 / 94.1 -50% | 46.9 / 74.4 -37% | 47.6 / 75.8 -37% | 46.6 / 74.7 -38% | 52.4 / 77.2 -32% |
| the most memory it had, MiB | 109 / 163 -33% | 111 / 163 -32% | 109 / 165 -34% | 107 / 180 -40% | 113 / 177 -36% |

### Omap keys, values of 100 bytes, 100000 entries, 64 MiB for metadata

| | 16 | 128, begin alike | 128, differ | 512, begin alike | 512, differ |
|---|---|---|---|---|---|
| new, 16 at once: a second | 40456 / 27981 +45% | 40124 / 27713 +45% | 38365 / 27426 +40% | 39318 / 27588 +43% | 37620 / 27419 +37% |
| new, 16 at once: p50, us | 372 / 549 -32% | 367 / 559 -34% | 377 / 557 -32% | 376 / 564 -33% | 387 / 558 -31% |
| new, 16 at once: p99, us | 1553 / 1183 +31% | 1560 / 1054 ~ | 1678 / 1156 ~ | 1578 / 972 +62% | 1661 / 1249 +33% |
| written again, 1: a second | 10650 / 8909 +20% | 10518 / 8892 +18% | 10444 / 8651 +21% | 10655 / 7690 +39% | 10401 / 8820 +18% |
| written again, 1: p50, us | 93.9 / 104 -10% | 94.0 / 105 -10% | 94.6 / 107 -11% | 93.4 / 111 -16% | 96.8 / 107 -9% |
| written again, 1: p99, us | 116 / 157 -26% | 120 / 168 -29% | 115 / 166 -31% | 114 / 699 -84% | 117 / 161 -27% |
| written again, 16: a second | 41094 / 32450 +27% | 39600 / 30756 +29% | 39675 / 29816 +33% | 39211 / 31508 +24% | 37095 / 31986 +16% |
| written again, 16: p50, us | 369 / 471 -22% | 378 / 502 -25% | 380 / 514 -26% | 386 / 485 -20% | 400 / 473 -15% |
| written again, 16: p99, us | 1393 / 885 ~ | 1467 / 947 ~ | 1428 / 1076 +33% | 1484 / 1015 +46% | 1557 / 1062 +47% |
| read, 1: a second | 35477 / 23374 +52% | 35645 / 23491 +52% | 34598 / 21545 +61% | 35555 / 21406 +66% | 16520 / 12041 +37% |
| read, 1: p50, us | 27.3 / 40.1 -32% | 27.6 / 39.5 -30% | 27.9 / 40.9 -32% | 27.5 / 41.1 -33% | 79.2 / 95.5 -17% |
| read, 1: p99, us | 35.4 / 63.5 -44% | 33.7 / 64.9 -48% | 37.2 / 106 -65% | 34.2 / 104 -67% | 100 / 133 -25% |
| read, 16: a second | 179647 / 90472 +99% | 167316 / 88020 +90% | 167737 / 83241 +102% | 172241 / 78365 +120% | 94242 / 60380 +56% |
| read, 16: p50, us | 87.1 / 156 -44% | 90.9 / 158 -42% | 92.0 / 170 -46% | 90.8 / 182 -50% | 155 / 251 -38% |
| read, 16: p99, us | 173 / 446 -61% | 193 / 468 -59% | 192 / 473 -59% | 183 / 518 -65% | 378 / 568 -33% |
| read after a restart, 1: a second | 27544 / 19976 +38% | 27533 / 18708 +47% | 21960 / 14899 +47% | 23266 / 13085 +78% | 12604 / 9696 +30% |
| read after a restart, 1: p50, us | 28.0 / 40.1 -30% | 28.0 / 41.9 -33% | 28.9 / 47.7 -39% | 29.3 / 58.2 -50% | 89.3 / 99.7 -10% |
| read after a restart, 1: p99, us | 97.6 / 112 -13% | 98.7 / 123 -19% | 99.0 / 126 -22% | 108 / 146 -26% | 136 / 152 ~ |
| read after a restart, 16: a second | 180443 / 86338 +109% | 175331 / 88928 +97% | 178330 / 78113 +128% | 166954 / 78663 +112% | 88860 / 57422 +55% |
| read after a restart, 16: p50, us | 86.8 / 156 -45% | 89.2 / 158 -44% | 87.3 / 180 -51% | 92.9 / 182 -49% | 173 / 258 -33% |
| read after a restart, 16: p99, us | 173 / 460 -62% | 178 / 481 -63% | 176 / 595 -70% | 192 / 515 -63% | 380 / 621 -39% |
| index, MiB | 33.3 / 9.01 +269% | 33.0 / 9.12 +261% | 43.6 / 20.0 +118% | 36.7 / 9.21 +298% | 99.6 / 55.6 +79% |
| written to the drive for each write, KiB | 2.98 / 2.59 +15% | 3.08 / 2.66 +16% | 3.67 / 2.69 +36% | 3.70 / 3.01 +23% | 5.50 / 3.12 +77% |
| memory of the OSD, MiB | 145 / 163 -11% | 152 / 162 -7% | 146 / 163 -10% | 146 / 163 -11% | 159 / 166 -4% |
| the most memory it had, MiB | 192 / 262 -27% | 193 / 260 -26% | 195 / 260 -25% | 191 / 271 -29% | 203 / 268 -24% |

### Object names, values of 100 bytes, 100000 entries, 4 GiB in all

| | 16 | 512 |
|---|---|---|
| new, 16 at once: a second | 29178 / 10860 +169% | 26086 / 9869 +164% |
| new, 16 at once: p50, us | 487 / 1411 -65% | 565 / 1546 -63% |
| new, 16 at once: p99, us | 2298 / 3102 -26% | 2169 / 3368 -36% |
| written again, 1: a second | 8902 / 7376 +21% | 8415 / 6833 +23% |
| written again, 1: p50, us | 112 / 130 -14% | 116 / 136 -14% |
| written again, 1: p99, us | 135 / 191 -29% | 140 / 214 -35% |
| written again, 16: a second | 29353 / 19711 +49% | 28023 / 18066 +55% |
| written again, 16: p50, us | 488 / 787 -38% | 513 / 835 -39% |
| written again, 16: p99, us | 2242 / 1346 +67% | 2195 / 1471 ~ |
| read, 1: a second | 35930 / 23829 +51% | 32724 / 21934 +49% |
| read, 1: p50, us | 27.4 / 40.9 -33% | 28.7 / 43.7 -34% |
| read, 1: p99, us | 33.7 / 58.1 -42% | 38.8 / 65.0 -40% |
| read, 16: a second | 175339 / 83301 +110% | 163784 / 78785 +108% |
| read, 16: p50, us | 84.1 / 171 -51% | 95.0 / 182 -48% |
| read, 16: p99, us | 186 / 513 -64% | 195 / 515 -62% |
| read after a restart, 1: a second | 10054 / 6228 +61% | 7047 / 5744 +23% |
| read after a restart, 1: p50, us | 86.9 / 162 -46% | 142 / 168 -15% |
| read after a restart, 1: p99, us | 153 / 225 -32% | 191 / 233 -18% |
| read after a restart, 16: a second | 83458 / 34834 +140% | 68468 / 27761 +147% |
| read after a restart, 16: p50, us | 187 / 424 -56% | 221 / 534 -59% |
| read after a restart, 16: p99, us | 310 / 1004 -69% | 461 / 1285 -64% |
| index, MiB | 30.2 / 20.9 +45% | 144 / 71.5 +102% |
| written to the drive for each write, KiB | 6.81 / 10.6 -36% | 10.4 / 12.1 -14% |
| memory of the OSD, MiB | 661 / 872 -24% | 937 / 1371 -32% |
| the most memory it had, MiB | 710 / 1041 -32% | 1027 / 1580 -35% |

### Omap keys, values of 100 bytes, 100000 entries, 4 GiB in all

| | 16 | 512, differ |
|---|---|---|
| new, 16 at once: a second | 41529 / 27611 +50% | 40199 / 28239 +42% |
| new, 16 at once: p50, us | 354 / 556 -36% | 367 / 549 -33% |
| new, 16 at once: p99, us | 1574 / 1186 +33% | 1670 / 940 +78% |
| written again, 1: a second | 10658 / 9231 +15% | 10544 / 9082 +16% |
| written again, 1: p50, us | 94.6 / 103 -9% | 93.9 / 106 -11% |
| written again, 1: p99, us | 112 / 150 -25% | 114 / 150 -24% |
| written again, 16: a second | 40938 / 32188 +27% | 40614 / 32153 +26% |
| written again, 16: p50, us | 374 / 474 -21% | 377 / 484 -22% |
| written again, 16: p99, us | 1286 / 1127 ~ | 1336 / 866 +54% |
| read, 1: a second | 35593 / 24107 +48% | 35126 / 20060 +75% |
| read, 1: p50, us | 27.5 / 39.6 -31% | 28.1 / 43.4 -35% |
| read, 1: p99, us | 34.8 / 61.5 -43% | 34.2 / 79.4 -57% |
| read, 16: a second | 187087 / 93108 +101% | 171025 / 84738 +102% |
| read, 16: p50, us | 83.4 / 154 -46% | 91.2 / 168 -46% |
| read, 16: p99, us | 164 / 424 -61% | 184 / 476 -61% |
| read after a restart, 1: a second | 28684 / 16662 +72% | 12707 / 11302 +12% |
| read after a restart, 1: p50, us | 27.9 / 46.8 -40% | 89.3 / 97.5 -8% |
| read after a restart, 1: p99, us | 96.1 / 126 -24% | 130 / 132 ~ |
| read after a restart, 16: a second | 187223 / 85954 +118% | 124447 / 73762 +69% |
| read after a restart, 16: p50, us | 83.3 / 166 -50% | 113 / 189 -40% |
| read after a restart, 16: p99, us | 166 / 465 -64% | 359 / 578 -38% |
| index, MiB | 31.7 / 9.02 +251% | 85.2 / 56.6 +51% |
| written to the drive for each write, KiB | 2.68 / 2.60 +3% | 3.95 / 3.04 +30% |
| memory of the OSD, MiB | 146 / 174 -16% | 201 / 230 -12% |
| the most memory it had, MiB | 211 / 273 -23% | 285 / 342 -17% |

### Object names, values of 100 bytes, 5000 entries, nvosd, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 30523 (27917 to 30947) | 30485 (19966 to 30889) ~ | 27060 (26663 to 27242) -11% |
| new, 16 at once: p50, us | 484 (482 to 496) | 508 (488 to 590) ~ | 560 (553 to 573) +16% |
| new, 16 at once: p99, us | 1767 (1475 to 3063) | 1612 (1476 to 2664) ~ | 1676 (1597 to 1870) ~ |
| written again, 1: a second | 9010 (8807 to 9069) | 8902 (8726 to 8944) ~ | 8590 (8577 to 8618) -5% |
| written again, 1: p50, us | 111 (111 to 113) | 112 (111 to 114) ~ | 115 (114 to 117) +3% |
| written again, 1: p99, us | 130 (130 to 132) | 133 (132 to 138) ~ | 138 (137 to 143) +6% |
| written again, 16: a second | 30740 (29099 to 31328) | 30886 (29972 to 32111) ~ | 30148 (29985 to 30763) ~ |
| written again, 16: p50, us | 461 (447 to 481) | 465 (445 to 470) ~ | 486 (467 to 489) ~ |
| written again, 16: p99, us | 2222 (2134 to 2263) | 2030 (1998 to 2267) ~ | 1993 (1861 to 2167) ~ |
| read, 1: a second | 36872 (36253 to 36982) | 35881 (33733 to 36748) ~ | 35188 (34907 to 35295) -5% |
| read, 1: p50, us | 26.7 (26.6 to 26.7) | 27.1 (26.8 to 27.8) +1% | 28.0 (27.9 to 28.0) +5% |
| read, 1: p99, us | 32.9 (32.5 to 33.9) | 35.6 (32.9 to 40.3) ~ | 34.4 (33.9 to 36.1) ~ |
| read, 16: a second | 193513 (183954 to 221693) | 196395 (191752 to 217493) ~ | 193705 (146628 to 203227) ~ |
| read, 16: p50, us | 80.1 (69.4 to 83.2) | 76.0 (70.6 to 81.2) ~ | 77.2 (75.7 to 107) ~ |
| read, 16: p99, us | 161 (132 to 170) | 161 (135 to 162) ~ | 160 (146 to 192) ~ |
| read after a restart, 1: a second | 11520 (11484 to 11564) | 10985 (10418 to 11036) -5% | 9505 (9387 to 9612) -17% |
| read after a restart, 1: p50, us | 84.4 (84.3 to 84.7) | 86.0 (84.9 to 86.2) +2% | 89.0 (88.9 to 90.3) +5% |
| read after a restart, 1: p99, us | 143 (142 to 143) | 148 (147 to 155) +4% | 154 (153 to 155) +7% |
| read after a restart, 16: a second | 91550 (87471 to 91756) | 93421 (83596 to 93428) ~ | 85102 (79424 to 87390) -7% |
| read after a restart, 16: p50, us | 174 (171 to 181) | 167 (166 to 189) ~ | 185 (178 to 198) ~ |
| read after a restart, 16: p99, us | 294 (283 to 295) | 283 (282 to 314) ~ | 307 (304 to 318) +5% |
| index, MiB | 1.59 (1.59 to 1.59) | 2.75 (2.75 to 2.75) +73% | 7.30 (7.30 to 7.30) +358% |
| written to the drive for each write, KiB | 6.59 (6.57 to 6.59) | 7.23 (7.22 to 7.24) +10% | 9.23 (9.23 to 9.24) +40% |
| memory of the OSD, MiB | 72.1 (72.0 to 74.5) | 77.2 (75.4 to 78.1) +7% | 86.8 (86.5 to 86.8) +20% |
| the most memory it had, MiB | 114 (112 to 117) | 119 (117 to 119) ~ | 149 (149 to 151) +31% |

### Object names, values of 100 bytes, 100000 entries, nvosd, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 27387 (27070 to 27551) | 25466 (25169 to 25703) -7% | 19548 (19267 to 19918) -29% |
| new, 16 at once: p50, us | 536 (524 to 537) | 577 (566 to 586) +8% | 754 (748 to 761) +41% |
| new, 16 at once: p99, us | 2198 (1975 to 2238) | 2080 (2021 to 2324) ~ | 2345 (2226 to 2631) ~ |
| written again, 1: a second | 8752 (8728 to 8967) | 9004 (8777 to 9266) ~ | 6515 (6223 to 6683) -26% |
| written again, 1: p50, us | 111 (109 to 112) | 109 (106 to 109) ~ | 160 (159 to 162) +44% |
| written again, 1: p99, us | 140 (136 to 148) | 139 (136 to 146) ~ | 292 (272 to 319) +108% |
| written again, 16: a second | 29554 (29472 to 30153) | 24280 (23689 to 24297) -18% | 20265 (20145 to 20744) -31% |
| written again, 16: p50, us | 488 (480 to 488) | 590 (588 to 611) +21% | 723 (700 to 743) +48% |
| written again, 16: p99, us | 2088 (1646 to 2200) | 2306 (2221 to 2413) +10% | 2552 (2261 to 2590) +22% |
| read, 1: a second | 33966 (32960 to 34970) | 34345 (33006 to 34605) ~ | 16640 (16389 to 16692) -51% |
| read, 1: p50, us | 28.8 (28.3 to 29.4) | 28.8 (28.6 to 29.4) ~ | 36.0 (35.1 to 37.0) +25% |
| read, 1: p99, us | 35.8 (34.3 to 39.5) | 34.8 (33.8 to 39.7) ~ | 102 (100 to 103) +185% |
| read, 16: a second | 156617 (139398 to 160807) | 145606 (145485 to 175372) ~ | 74720 (74331 to 85782) -52% |
| read, 16: p50, us | 97.5 (97.2 to 107) | 102 (88.3 to 104) ~ | 207 (168 to 209) +113% |
| read, 16: p99, us | 209 (201 to 257) | 231 (174 to 237) ~ | 412 (397 to 419) +98% |
| read after a restart, 1: a second | 9682 (9625 to 10141) | 8442 (8411 to 8544) -13% | 7361 (7222 to 7369) -24% |
| read after a restart, 1: p50, us | 88.0 (86.4 to 88.3) | 132 (131 to 132) +50% | 139 (139 to 139) +58% |
| read after a restart, 1: p99, us | 155 (150 to 157) | 160 (160 to 170) +3% | 192 (188 to 194) +24% |
| read after a restart, 16: a second | 83496 (82296 to 86119) | 80897 (78991 to 83699) ~ | 55101 (54097 to 57802) -34% |
| read after a restart, 16: p50, us | 190 (186 to 194) | 194 (190 to 198) ~ | 275 (264 to 283) +45% |
| read after a restart, 16: p99, us | 331 (308 to 331) | 362 (338 to 397) +9% | 529 (494 to 538) +60% |
| index, MiB | 30.7 (30.6 to 30.7) | 57.4 (57.4 to 57.5) +87% | 167 (167 to 167) +445% |
| written to the drive for each write, KiB | 7.51 (7.48 to 7.52) | 9.37 (9.35 to 9.38) +25% | 12.5 (12.5 to 12.5) +66% |
| memory of the OSD, MiB | 606 (605 to 612) | 629 (627 to 630) +4% | 714 (714 to 715) +18% |
| the most memory it had, MiB | 632 (628 to 637) | 660 (657 to 660) +4% | 755 (755 to 755) +20% |

### Object names, values of 4096 bytes, 2000 entries, nvosd, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 31902 (29607 to 32313) | 27101 (26752 to 29699) ~ | 29242 (29167 to 29652) ~ |
| new, 16 at once: p50, us | 472 (466 to 479) | 520 (487 to 522) +10% | 534 (530 to 541) +13% |
| new, 16 at once: p99, us | 1750 (1549 to 1892) | 2346 (1849 to 2646) ~ | 1013 (950 to 1120) -42% |
| written again, 1: a second | 8695 (8242 to 9034) | 8760 (8700 to 8817) ~ | 8651 (8410 to 8844) ~ |
| written again, 1: p50, us | 112 (111 to 114) | 113 (113 to 114) ~ | 116 (113 to 116) ~ |
| written again, 1: p99, us | 141 (134 to 159) | 137 (133 to 138) ~ | 136 (136 to 147) ~ |
| written again, 16: a second | 30157 (29675 to 30906) | 30327 (29837 to 30601) ~ | 31724 (27533 to 32197) ~ |
| written again, 16: p50, us | 483 (454 to 484) | 464 (459 to 484) ~ | 462 (457 to 481) ~ |
| written again, 16: p99, us | 2121 (2040 to 2295) | 2226 (2042 to 2230) ~ | 1954 (1893 to 2288) ~ |
| read, 1: a second | 36099 (35954 to 36324) | 35732 (34523 to 35972) ~ | 33536 (31791 to 35019) -7% |
| read, 1: p50, us | 27.2 (27.1 to 27.3) | 27.6 (27.5 to 28.0) +1% | 28.8 (28.1 to 28.8) +6% |
| read, 1: p99, us | 33.0 (32.3 to 35.8) | 33.2 (32.2 to 36.9) ~ | 38.9 (34.3 to 43.1) ~ |
| read, 16: a second | 189090 (188733 to 209111) | 184406 (145652 to 209046) ~ | 186684 (139908 to 200790) ~ |
| read, 16: p50, us | 82.3 (73.6 to 82.4) | 84.2 (73.4 to 108) ~ | 81.9 (76.5 to 112) ~ |
| read, 16: p99, us | 164 (142 to 166) | 171 (143 to 193) ~ | 163 (147 to 201) ~ |
| read after a restart, 1: a second | 11485 (11464 to 11555) | 11038 (9897 to 11131) -4% | 9476 (9375 to 9620) -17% |
| read after a restart, 1: p50, us | 85.3 (85.0 to 85.8) | 86.5 (86.1 to 86.7) +1% | 90.5 (89.8 to 92.8) +6% |
| read after a restart, 1: p99, us | 141 (139 to 144) | 151 (143 to 170) ~ | 161 (156 to 168) +14% |
| read after a restart, 16: a second | 87526 (86556 to 88507) | 84746 (79969 to 90847) ~ | 83973 (71737 to 86206) -4% |
| read after a restart, 16: p50, us | 178 (173 to 180) | 185 (168 to 191) ~ | 185 (180 to 217) ~ |
| read after a restart, 16: p99, us | 296 (293 to 305) | 297 (294 to 311) ~ | 330 (307 to 334) +12% |
| index, MiB | 0.68 (0.68 to 0.68) | 1.14 (1.14 to 1.14) +68% | 2.96 (2.96 to 2.96) +336% |
| written to the drive for each write, KiB | 6.55 (6.51 to 6.59) | 7.18 (7.15 to 7.18) +10% | 8.89 (8.88 to 8.90) +36% |
| memory of the OSD, MiB | 52.1 (51.4 to 56.9) | 53.1 (52.7 to 53.9) ~ | 59.7 (59.7 to 60.1) +15% |
| the most memory it had, MiB | 103 (100 to 105) | 109 (108 to 109) +6% | 140 (140 to 144) +36% |

### Object names, values of 1048576 bytes, 400 entries, nvosd, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 3686 (3376 to 3724) | 3273 (3229 to 3767) ~ | 3294 (3253 to 3398) ~ |
| new, 16 at once: p50, us | 4276 (4142 to 4600) | 4722 (4108 to 4760) ~ | 4678 (4614 to 4756) +9% |
| new, 16 at once: p99, us | 8997 (8737 to 11554) | 9550 (9359 to 9998) ~ | 10547 (9838 to 11181) ~ |
| written again, 1: a second | 1940 (1930 to 1960) | 1975 (1931 to 1991) ~ | 1871 (1867 to 1927) -4% |
| written again, 1: p50, us | 500 (485 to 503) | 490 (486 to 501) ~ | 501 (494 to 513) ~ |
| written again, 1: p99, us | 839 (639 to 1318) | 744 (644 to 833) ~ | 676 (668 to 1361) ~ |
| written again, 16: a second | 3879 (3551 to 3913) | 3756 (3656 to 3842) ~ | 3606 (3591 to 3680) ~ |
| written again, 16: p50, us | 4125 (4098 to 4570) | 4360 (4121 to 4397) ~ | 4361 (4344 to 4492) ~ |
| written again, 16: p99, us | 7993 (7660 to 8650) | 8128 (7872 to 9764) ~ | 8709 (8579 to 10518) ~ |
| read, 1: a second | 5628 (5510 to 5820) | 5718 (5460 to 5753) ~ | 5715 (5653 to 5866) ~ |
| read, 1: p50, us | 166 (164 to 174) | 165 (165 to 190) ~ | 166 (164 to 169) ~ |
| read, 1: p99, us | 288 (280 to 306) | 222 (214 to 236) -23% | 339 (241 to 344) ~ |
| read, 16: a second | 10665 (6702 to 11350) | 10477 (9761 to 11146) ~ | 10183 (10009 to 11922) ~ |
| read, 16: p50, us | 1505 (1364 to 2301) | 1526 (1368 to 1629) ~ | 1579 (1293 to 1601) ~ |
| read, 16: p99, us | 3826 (3167 to 5325) | 3826 (3474 to 4166) ~ | 3792 (3032 to 3829) ~ |
| read after a restart, 1: a second | 1261 (1246 to 1341) | 1327 (1305 to 1329) ~ | 1331 (1293 to 1336) ~ |
| read after a restart, 1: p50, us | 728 (723 to 750) | 733 (732 to 733) ~ | 734 (724 to 750) ~ |
| read after a restart, 1: p99, us | 2761 (910 to 2795) | 1113 (1064 to 1592) ~ | 1071 (1000 to 1177) ~ |
| read after a restart, 16: a second | 3266 (3096 to 3458) | 3381 (3179 to 3427) ~ | 3367 (3249 to 3454) ~ |
| read after a restart, 16: p50, us | 4676 (4645 to 5367) | 4749 (4696 to 5184) ~ | 4888 (4700 to 5108) ~ |
| read after a restart, 16: p99, us | 8515 (8447 to 8602) | 8025 (7897 to 8563) ~ | 8686 (7641 to 9463) ~ |
| index, MiB | 0.71 (0.71 to 0.71) | 0.80 (0.79 to 0.80) +12% | 1.18 (1.18 to 1.18) +66% |
| written to the drive for each write, KiB | 1029 (1029 to 1029) | 1030 (1030 to 1030) +0% | 1034 (1033 to 1034) +0% |
| memory of the OSD, MiB | 443 (441 to 443) | 441 (441 to 443) ~ | 444 (442 to 445) ~ |
| the most memory it had, MiB | 446 (444 to 446) | 445 (444 to 447) ~ | 447 (445 to 448) ~ |

### Omap keys, values of 100 bytes, 5000 entries, nvosd, 64 MiB for metadata

| | 16 | 128, begin alike | 128, differ | 512, begin alike | 512, differ |
|---|---|---|---|---|---|
| new, 16 at once: a second | 39506 (34451 to 46048) | 43244 (43116 to 44147) ~ | 43198 (43093 to 44226) ~ | 44500 (42256 to 44937) ~ | 42790 (40864 to 43746) ~ |
| new, 16 at once: p50, us | 374 (336 to 400) | 360 (350 to 364) ~ | 351 (344 to 357) ~ | 343 (340 to 356) ~ | 362 (358 to 373) ~ |
| new, 16 at once: p99, us | 789 (675 to 3156) | 667 (645 to 1052) ~ | 1178 (690 to 1546) ~ | 958 (668 to 1536) ~ | 687 (661 to 1041) ~ |
| written again, 1: a second | 10573 (10565 to 10681) | 10579 (10407 to 10646) ~ | 10412 (9619 to 10664) ~ | 10461 (10454 to 10471) -1% | 10503 (10454 to 10685) ~ |
| written again, 1: p50, us | 93.8 (93.7 to 94.6) | 94.6 (92.6 to 95.0) ~ | 95.0 (93.0 to 96.8) ~ | 94.9 (92.2 to 95.6) ~ | 94.0 (93.3 to 94.9) ~ |
| written again, 1: p99, us | 114 (113 to 123) | 118 (118 to 121) ~ | 121 (121 to 137) ~ | 120 (112 to 123) ~ | 114 (112 to 121) ~ |
| written again, 16: a second | 40747 (34263 to 42059) | 40812 (39189 to 42107) ~ | 41227 (41127 to 43394) ~ | 41192 (40410 to 41728) ~ | 41334 (39517 to 41618) ~ |
| written again, 16: p50, us | 368 (356 to 382) | 372 (369 to 383) ~ | 369 (353 to 374) ~ | 363 (360 to 378) ~ | 367 (363 to 387) ~ |
| written again, 16: p99, us | 1703 (1654 to 2715) | 1032 (1020 to 1514) -39% | 1244 (1040 to 1606) -27% | 1483 (1414 to 1838) ~ | 1360 (1112 to 1520) -20% |
| read, 1: a second | 35258 (33806 to 35982) | 35660 (34844 to 35867) ~ | 35254 (34874 to 35769) ~ | 35631 (34541 to 35714) ~ | 34685 (33386 to 35305) ~ |
| read, 1: p50, us | 27.4 (27.3 to 27.5) | 27.2 (27.2 to 27.5) ~ | 27.5 (27.4 to 27.9) ~ | 27.7 (27.6 to 27.7) +1% | 27.9 (27.9 to 28.2) +2% |
| read, 1: p99, us | 34.7 (33.4 to 40.9) | 37.5 (35.9 to 38.5) ~ | 35.0 (34.3 to 39.4) ~ | 34.3 (33.1 to 37.1) ~ | 38.0 (33.4 to 40.4) ~ |
| read, 16: a second | 182519 (136686 to 196740) | 205442 (190232 to 209293) ~ | 183801 (169893 to 204887) ~ | 183830 (168612 to 200941) ~ | 200154 (195312 to 201005) ~ |
| read, 16: p50, us | 83.9 (76.3 to 114) | 74.9 (73.6 to 78.1) ~ | 84.8 (75.1 to 86.5) ~ | 84.7 (76.6 to 89.0) ~ | 76.9 (76.7 to 78.6) ~ |
| read, 16: p99, us | 170 (161 to 213) | 146 (140 to 163) ~ | 168 (146 to 191) ~ | 167 (148 to 191) ~ | 150 (147 to 155) -12% |
| read after a restart, 1: a second | 31388 (28986 to 31665) | 29530 (26120 to 30689) ~ | 28192 (28142 to 28290) -10% | 29990 (29869 to 30059) ~ | 19907 (19370 to 20009) -37% |
| read after a restart, 1: p50, us | 27.3 (27.2 to 27.5) | 27.6 (27.4 to 27.8) ~ | 27.5 (27.5 to 27.6) ~ | 27.6 (27.2 to 27.7) ~ | 29.9 (29.7 to 33.0) +10% |
| read after a restart, 1: p99, us | 96.8 (94.5 to 105) | 102 (97.8 to 109) ~ | 99.0 (98.3 to 99.4) ~ | 100 (98.9 to 105) ~ | 104 (103 to 109) ~ |
| read after a restart, 16: a second | 184458 (146183 to 208230) | 203386 (198924 to 207555) ~ | 187742 (184804 to 206562) ~ | 179766 (164439 to 180386) ~ | 192716 (182728 to 197231) ~ |
| read after a restart, 16: p50, us | 82.5 (71.4 to 105) | 73.7 (72.3 to 74.4) ~ | 81.4 (73.0 to 81.6) ~ | 84.4 (83.1 to 84.5) ~ | 78.1 (76.5 to 82.0) ~ |
| read after a restart, 16: p99, us | 164 (135 to 185) | 142 (139 to 147) ~ | 160 (138 to 164) ~ | 172 (167 to 186) ~ | 162 (152 to 171) ~ |
| index, MiB | 1.67 (1.67 to 1.67) | 1.81 (1.80 to 1.81) +8% | 2.23 (2.23 to 2.23) +33% | 1.90 (1.90 to 1.91) +14% | 4.35 (4.35 to 4.35) +160% |
| written to the drive for each write, KiB | 2.53 (2.47 to 2.60) | 2.54 (2.42 to 2.56) ~ | 2.56 (2.52 to 2.57) ~ | 2.72 (2.72 to 2.74) +8% | 2.84 (2.81 to 2.85) +12% |
| memory of the OSD, MiB | 47.4 (47.3 to 48.6) | 46.9 (46.6 to 49.3) ~ | 47.6 (47.5 to 48.1) ~ | 46.6 (46.6 to 54.0) ~ | 52.4 (49.1 to 54.7) +10% |
| the most memory it had, MiB | 109 (99.3 to 110) | 111 (109 to 111) ~ | 109 (107 to 111) ~ | 107 (105 to 115) ~ | 113 (109 to 114) ~ |

### Omap keys, values of 100 bytes, 100000 entries, nvosd, 64 MiB for metadata

| | 16 | 128, begin alike | 128, differ | 512, begin alike | 512, differ |
|---|---|---|---|---|---|
| new, 16 at once: a second | 40456 (39538 to 41211) | 40124 (39443 to 43524) ~ | 38365 (38225 to 41863) ~ | 39318 (39089 to 39768) ~ | 37620 (37069 to 40097) ~ |
| new, 16 at once: p50, us | 372 (356 to 381) | 367 (343 to 372) ~ | 377 (355 to 383) ~ | 376 (373 to 379) ~ | 387 (370 to 391) ~ |
| new, 16 at once: p99, us | 1553 (1236 to 1675) | 1560 (1475 to 1604) ~ | 1678 (1438 to 1855) ~ | 1578 (1494 to 1629) ~ | 1661 (1329 to 1924) ~ |
| written again, 1: a second | 10650 (10502 to 10932) | 10518 (9997 to 10610) ~ | 10444 (10412 to 10489) -2% | 10655 (10608 to 10690) ~ | 10401 (10228 to 10557) ~ |
| written again, 1: p50, us | 93.9 (90.8 to 95.7) | 94.0 (93.9 to 94.9) ~ | 94.6 (94.0 to 95.1) ~ | 93.4 (92.7 to 94.0) ~ | 96.8 (94.9 to 97.3) ~ |
| written again, 1: p99, us | 116 (113 to 123) | 120 (115 to 140) ~ | 115 (113 to 127) ~ | 114 (114 to 114) ~ | 117 (111 to 123) ~ |
| written again, 16: a second | 41094 (39413 to 43206) | 39600 (38990 to 42976) ~ | 39675 (37551 to 39938) ~ | 39211 (38499 to 39680) ~ | 37095 (36619 to 37720) -10% |
| written again, 16: p50, us | 369 (351 to 385) | 378 (354 to 383) ~ | 380 (377 to 401) ~ | 386 (382 to 389) ~ | 400 (399 to 402) +9% |
| written again, 16: p99, us | 1393 (1075 to 1461) | 1467 (889 to 1490) ~ | 1428 (1377 to 1506) ~ | 1484 (1264 to 1633) ~ | 1557 (1215 to 1624) ~ |
| read, 1: a second | 35477 (34786 to 36666) | 35645 (35642 to 36084) ~ | 34598 (31917 to 35691) ~ | 35555 (35304 to 36202) ~ | 16520 (16144 to 17121) -53% |
| read, 1: p50, us | 27.3 (27.0 to 27.6) | 27.6 (27.3 to 27.6) ~ | 27.9 (27.7 to 28.6) +2% | 27.5 (27.3 to 27.6) ~ | 79.2 (75.8 to 79.3) +190% |
| read, 1: p99, us | 35.4 (31.9 to 37.5) | 33.7 (33.3 to 34.2) ~ | 37.2 (33.0 to 43.9) ~ | 34.2 (33.3 to 37.1) ~ | 100 (96.3 to 104) +183% |
| read, 16: a second | 179647 (134860 to 180724) | 167316 (135772 to 168723) ~ | 167737 (137605 to 202997) ~ | 172241 (166884 to 198729) ~ | 94242 (87529 to 97588) -48% |
| read, 16: p50, us | 87.1 (86.3 to 115) | 90.9 (89.8 to 113) ~ | 92.0 (75.9 to 114) ~ | 90.8 (77.8 to 91.3) ~ | 155 (155 to 174) +78% |
| read, 16: p99, us | 173 (172 to 214) | 193 (191 to 206) ~ | 192 (146 to 207) ~ | 183 (149 to 188) ~ | 378 (348 to 431) +119% |
| read after a restart, 1: a second | 27544 (27260 to 27910) | 27533 (27506 to 28041) ~ | 21960 (21786 to 22035) -20% | 23266 (23225 to 24613) -16% | 12604 (11309 to 12690) -54% |
| read after a restart, 1: p50, us | 28.0 (27.8 to 28.3) | 28.0 (27.6 to 28.4) ~ | 28.9 (28.8 to 29.1) +3% | 29.3 (28.5 to 29.6) +5% | 89.3 (89.2 to 89.9) +219% |
| read after a restart, 1: p99, us | 97.6 (97.3 to 102) | 98.7 (97.9 to 104) ~ | 99.0 (97.9 to 100) ~ | 108 (102 to 114) ~ | 136 (132 to 145) +40% |
| read after a restart, 16: a second | 180443 (142430 to 181434) | 175331 (139738 to 178853) ~ | 178330 (136181 to 200366) ~ | 166954 (156189 to 181850) ~ | 88860 (84969 to 92938) -51% |
| read after a restart, 16: p50, us | 86.8 (86.2 to 110) | 89.2 (86.9 to 112) ~ | 87.3 (76.3 to 115) ~ | 92.9 (83.8 to 98.4) ~ | 173 (161 to 186) +100% |
| read after a restart, 16: p99, us | 173 (172 to 199) | 178 (175 to 202) ~ | 176 (149 to 214) ~ | 192 (173 to 211) ~ | 380 (370 to 407) +120% |
| index, MiB | 33.3 (33.3 to 33.4) | 33.0 (33.0 to 33.0) -1% | 43.6 (43.5 to 43.6) +31% | 36.7 (36.7 to 36.7) +10% | 99.6 (99.5 to 99.6) +199% |
| written to the drive for each write, KiB | 2.98 (2.86 to 3.01) | 3.08 (3.05 to 3.18) +3% | 3.67 (3.66 to 3.67) +23% | 3.70 (3.69 to 3.74) +24% | 5.50 (5.48 to 5.50) +85% |
| memory of the OSD, MiB | 145 (144 to 151) | 152 (144 to 153) ~ | 146 (145 to 151) ~ | 146 (146 to 154) ~ | 159 (158 to 161) +10% |
| the most memory it had, MiB | 192 (189 to 197) | 193 (187 to 194) ~ | 195 (194 to 195) ~ | 191 (189 to 196) ~ | 203 (202 to 204) +6% |

### Object names, values of 100 bytes, 100000 entries, nvosd, 4 GiB in all

| | 16 | 512 |
|---|---|---|
| new, 16 at once: a second | 29178 (29118 to 29464) | 26086 (25080 to 26348) -11% |
| new, 16 at once: p50, us | 487 (486 to 495) | 565 (564 to 591) +16% |
| new, 16 at once: p99, us | 2298 (1971 to 2318) | 2169 (2132 to 2207) ~ |
| written again, 1: a second | 8902 (8459 to 8918) | 8415 (8405 to 8573) ~ |
| written again, 1: p50, us | 112 (112 to 114) | 116 (115 to 118) +4% |
| written again, 1: p99, us | 135 (135 to 149) | 140 (139 to 144) ~ |
| written again, 16: a second | 29353 (22191 to 29759) | 28023 (27719 to 28511) ~ |
| written again, 16: p50, us | 488 (480 to 546) | 513 (508 to 516) ~ |
| written again, 16: p99, us | 2242 (2228 to 3384) | 2195 (2139 to 2236) ~ |
| read, 1: a second | 35930 (35345 to 36113) | 32724 (32115 to 34447) -9% |
| read, 1: p50, us | 27.4 (27.4 to 27.4) | 28.7 (28.6 to 29.5) +5% |
| read, 1: p99, us | 33.7 (32.8 to 35.4) | 38.8 (34.9 to 41.9) ~ |
| read, 16: a second | 175339 (138453 to 181642) | 163784 (151501 to 164456) ~ |
| read, 16: p50, us | 84.1 (83.1 to 114) | 95.0 (94.4 to 101) ~ |
| read, 16: p99, us | 186 (168 to 205) | 195 (192 to 212) ~ |
| read after a restart, 1: a second | 10054 (9772 to 10075) | 7047 (6946 to 7469) -30% |
| read after a restart, 1: p50, us | 86.9 (86.7 to 87.7) | 142 (140 to 142) +63% |
| read after a restart, 1: p99, us | 153 (150 to 163) | 191 (183 to 194) +25% |
| read after a restart, 16: a second | 83458 (81323 to 89458) | 68468 (64399 to 70739) -18% |
| read after a restart, 16: p50, us | 187 (176 to 196) | 221 (219 to 240) +18% |
| read after a restart, 16: p99, us | 310 (294 to 348) | 461 (437 to 486) +49% |
| index, MiB | 30.2 (30.2 to 30.2) | 144 (144 to 144) +378% |
| written to the drive for each write, KiB | 6.81 (6.78 to 7.02) | 10.4 (10.4 to 10.4) +53% |
| memory of the OSD, MiB | 661 (659 to 662) | 937 (937 to 939) +42% |
| the most memory it had, MiB | 710 (701 to 711) | 1027 (1025 to 1028) +45% |

### Omap keys, values of 100 bytes, 100000 entries, nvosd, 4 GiB in all

| | 16 | 512, differ |
|---|---|---|
| new, 16 at once: a second | 41529 (39139 to 42649) | 40199 (39717 to 40553) ~ |
| new, 16 at once: p50, us | 354 (347 to 374) | 367 (362 to 374) ~ |
| new, 16 at once: p99, us | 1574 (1496 to 1637) | 1670 (1613 to 1737) ~ |
| written again, 1: a second | 10658 (10370 to 10845) | 10544 (10262 to 10746) ~ |
| written again, 1: p50, us | 94.6 (91.3 to 95.3) | 93.9 (92.3 to 96.8) ~ |
| written again, 1: p99, us | 112 (112 to 119) | 114 (114 to 122) ~ |
| written again, 16: a second | 40938 (39675 to 42823) | 40614 (39774 to 40867) ~ |
| written again, 16: p50, us | 374 (358 to 376) | 377 (374 to 384) ~ |
| written again, 16: p99, us | 1286 (1089 to 1553) | 1336 (1316 to 1352) ~ |
| read, 1: a second | 35593 (33122 to 36325) | 35126 (34505 to 35132) ~ |
| read, 1: p50, us | 27.5 (27.2 to 28.0) | 28.1 (28.0 to 28.2) ~ |
| read, 1: p99, us | 34.8 (32.5 to 43.4) | 34.2 (33.2 to 35.2) ~ |
| read, 16: a second | 187087 (181918 to 202606) | 171025 (167857 to 178018) -9% |
| read, 16: p50, us | 83.4 (75.8 to 85.1) | 91.2 (87.6 to 92.3) +9% |
| read, 16: p99, us | 164 (145 to 174) | 184 (174 to 187) ~ |
| read after a restart, 1: a second | 28684 (28616 to 28726) | 12707 (12139 to 12881) -56% |
| read after a restart, 1: p50, us | 27.9 (27.9 to 27.9) | 89.3 (89.0 to 90.4) +220% |
| read after a restart, 1: p99, us | 96.1 (95.7 to 96.7) | 130 (125 to 141) +35% |
| read after a restart, 16: a second | 187223 (186180 to 189979) | 124447 (117680 to 133600) -34% |
| read after a restart, 16: p50, us | 83.3 (77.7 to 84.0) | 113 (107 to 119) +36% |
| read after a restart, 16: p99, us | 166 (164 to 166) | 359 (319 to 371) +116% |
| index, MiB | 31.7 (31.7 to 31.7) | 85.2 (85.2 to 85.2) +169% |
| written to the drive for each write, KiB | 2.68 (2.68 to 2.75) | 3.95 (3.92 to 3.96) +47% |
| memory of the OSD, MiB | 146 (145 to 152) | 201 (201 to 201) +38% |
| the most memory it had, MiB | 211 (207 to 213) | 285 (282 to 285) +35% |

### Object names, values of 100 bytes, 5000 entries, BlueStore, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 10548 (10506 to 11343) | 10593 (9955 to 11212) ~ | 10611 (10323 to 11284) ~ |
| new, 16 at once: p50, us | 1447 (1360 to 1448) | 1418 (1394 to 1521) ~ | 1434 (1369 to 1473) ~ |
| new, 16 at once: p99, us | 3204 (2933 to 3402) | 3421 (2612 to 3884) ~ | 3386 (2973 to 3794) ~ |
| written again, 1: a second | 5729 (4956 to 5939) | 5382 (5364 to 5734) ~ | 6162 (5403 to 6252) ~ |
| written again, 1: p50, us | 169 (162 to 176) | 166 (166 to 169) ~ | 163 (159 to 168) ~ |
| written again, 1: p99, us | 256 (253 to 1273) | 801 (260 to 868) ~ | 227 (218 to 915) ~ |
| written again, 16: a second | 20349 (19751 to 21304) | 20727 (19071 to 20786) ~ | 19890 (17927 to 20011) ~ |
| written again, 16: p50, us | 755 (741 to 790) | 758 (748 to 812) ~ | 789 (787 to 846) ~ |
| written again, 16: p99, us | 1404 (1161 to 1406) | 1214 (1196 to 1708) ~ | 1274 (1217 to 2193) ~ |
| read, 1: a second | 24366 (20888 to 25159) | 24337 (22988 to 24402) ~ | 23370 (22774 to 23707) ~ |
| read, 1: p50, us | 39.8 (38.7 to 44.6) | 39.9 (39.8 to 40.2) ~ | 41.5 (41.2 to 42.1) ~ |
| read, 1: p99, us | 60.0 (57.2 to 70.9) | 59.1 (58.3 to 66.6) ~ | 61.6 (60.0 to 63.7) ~ |
| read, 16: a second | 88858 (77548 to 92202) | 88235 (81451 to 90135) ~ | 87741 (76591 to 88014) ~ |
| read, 16: p50, us | 160 (151 to 171) | 162 (157 to 175) ~ | 163 (159 to 173) ~ |
| read, 16: p99, us | 462 (455 to 736) | 459 (453 to 513) ~ | 487 (460 to 610) ~ |
| read after a restart, 1: a second | 8434 (8325 to 8539) | 7696 (7252 to 8020) -9% | 7467 (6766 to 7539) -11% |
| read after a restart, 1: p50, us | 111 (109 to 112) | 119 (112 to 124) ~ | 120 (116 to 133) +7% |
| read after a restart, 1: p99, us | 187 (187 to 197) | 217 (195 to 246) ~ | 205 (200 to 237) +10% |
| read after a restart, 16: a second | 36691 (32651 to 38069) | 36252 (35176 to 36405) ~ | 33995 (33015 to 34497) ~ |
| read after a restart, 16: p50, us | 408 (396 to 418) | 410 (408 to 411) ~ | 428 (423 to 441) +5% |
| read after a restart, 16: p99, us | 950 (914 to 2373) | 1032 (939 to 1173) ~ | 1079 (1035 to 2311) ~ |
| index, MiB | 1.07 (1.07 to 1.08) | 2.23 (2.23 to 2.24) +108% | 6.15 (6.14 to 6.15) +472% |
| written to the drive for each write, KiB | 10.4 (10.4 to 10.5) | 10.8 (10.7 to 10.8) +4% | 11.9 (11.9 to 12.0) +15% |
| memory of the OSD, MiB | 112 (110 to 112) | 118 (117 to 119) +6% | 142 (141 to 144) +27% |
| the most memory it had, MiB | 263 (258 to 270) | 284 (274 to 287) +8% | 345 (334 to 351) +31% |

### Object names, values of 100 bytes, 100000 entries, BlueStore, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 10672 (10426 to 10989) | 10238 (10200 to 10336) -4% | 10213 (10117 to 10396) -4% |
| new, 16 at once: p50, us | 1413 (1401 to 1473) | 1499 (1474 to 1501) +6% | 1496 (1471 to 1515) ~ |
| new, 16 at once: p99, us | 3150 (2919 to 4063) | 3219 (3165 to 3265) ~ | 3215 (3134 to 3223) ~ |
| written again, 1: a second | 4712 (4227 to 5509) | 4323 (3645 to 4499) ~ | 4490 (4097 to 4726) ~ |
| written again, 1: p50, us | 193 (189 to 200) | 208 (207 to 220) +8% | 214 (209 to 218) +11% |
| written again, 1: p99, us | 1212 (273 to 1309) | 1241 (994 to 1678) ~ | 324 (292 to 1049) ~ |
| written again, 16: a second | 17048 (15411 to 17383) | 16705 (16157 to 17121) ~ | 15413 (14667 to 16456) ~ |
| written again, 16: p50, us | 916 (904 to 1011) | 941 (918 to 954) ~ | 1012 (951 to 1045) ~ |
| written again, 16: p99, us | 1596 (1525 to 1735) | 1586 (1585 to 2201) ~ | 1848 (1676 to 2317) ~ |
| read, 1: a second | 7532 (6221 to 7703) | 6980 (6795 to 7089) ~ | 6445 (5336 to 6540) ~ |
| read, 1: p50, us | 154 (153 to 158) | 157 (157 to 160) ~ | 163 (162 to 184) +6% |
| read, 1: p99, us | 201 (186 to 438) | 211 (209 to 219) ~ | 215 (204 to 439) ~ |
| read, 16: a second | 34163 (32115 to 35973) | 33732 (30659 to 34102) ~ | 31916 (30363 to 31987) -7% |
| read, 16: p50, us | 434 (427 to 468) | 445 (440 to 476) ~ | 476 (473 to 492) +10% |
| read, 16: p99, us | 1183 (964 to 1202) | 1145 (1133 to 1542) ~ | 1086 (1070 to 1194) ~ |
| read after a restart, 1: a second | 5576 (5518 to 6251) | 4795 (4664 to 5353) -14% | 5637 (5430 to 5837) ~ |
| read after a restart, 1: p50, us | 164 (161 to 173) | 186 (178 to 192) +14% | 170 (167 to 174) ~ |
| read after a restart, 1: p99, us | 503 (223 to 528) | 1095 (377 to 1105) ~ | 236 (228 to 315) ~ |
| read after a restart, 16: a second | 33068 (30406 to 33286) | 30859 (30378 to 32197) ~ | 28557 (27322 to 30752) ~ |
| read after a restart, 16: p50, us | 452 (444 to 492) | 480 (466 to 486) ~ | 510 (486 to 524) ~ |
| read after a restart, 16: p99, us | 1060 (1053 to 1178) | 1181 (1060 to 1205) ~ | 1317 (1097 to 1642) ~ |
| index, MiB | 20.8 (20.8 to 21.0) | 44.7 (44.3 to 47.7) +115% | 77.5 (75.0 to 93.3) +272% |
| written to the drive for each write, KiB | 10.7 (10.6 to 10.7) | 11.0 (11.0 to 11.0) +3% | 12.2 (12.2 to 12.3) +14% |
| memory of the OSD, MiB | 309 (307 to 309) | 333 (330 to 334) +8% | 408 (406 to 409) +32% |
| the most memory it had, MiB | 432 (423 to 441) | 460 (456 to 465) +7% | 551 (550 to 561) +28% |

### Object names, values of 4096 bytes, 2000 entries, BlueStore, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 11750 (11603 to 12043) | 11556 (10776 to 11747) ~ | 11283 (10922 to 11351) -4% |
| new, 16 at once: p50, us | 1314 (1277 to 1324) | 1324 (1321 to 1426) ~ | 1368 (1367 to 1428) +4% |
| new, 16 at once: p99, us | 2556 (2341 to 2807) | 2682 (2588 to 2891) ~ | 2698 (2688 to 2722) ~ |
| written again, 1: a second | 6534 (6417 to 6655) | 5649 (5020 to 6479) ~ | 5918 (5420 to 5922) -9% |
| written again, 1: p50, us | 143 (142 to 148) | 155 (145 to 164) ~ | 161 (160 to 175) +13% |
| written again, 1: p99, us | 214 (208 to 216) | 801 (213 to 1185) ~ | 232 (224 to 302) +8% |
| written again, 16: a second | 20226 (20173 to 20590) | 19276 (18589 to 19938) -5% | 18940 (18849 to 19005) -6% |
| written again, 16: p50, us | 771 (760 to 772) | 809 (785 to 820) +5% | 819 (811 to 826) +6% |
| written again, 16: p99, us | 1278 (1251 to 1300) | 1414 (1290 to 1867) ~ | 1425 (1370 to 1463) +11% |
| read, 1: a second | 23433 (22976 to 24768) | 21446 (20715 to 25270) ~ | 23940 (20064 to 24824) ~ |
| read, 1: p50, us | 39.8 (39.0 to 39.8) | 43.0 (38.7 to 43.0) ~ | 40.3 (39.2 to 46.2) ~ |
| read, 1: p99, us | 61.8 (55.4 to 65.6) | 69.3 (51.5 to 72.4) ~ | 58.7 (53.7 to 75.4) ~ |
| read, 16: a second | 96141 (90935 to 98622) | 92915 (85943 to 96404) ~ | 94026 (85696 to 95383) ~ |
| read, 16: p50, us | 149 (147 to 156) | 156 (149 to 164) ~ | 152 (149 to 163) ~ |
| read, 16: p99, us | 410 (394 to 449) | 416 (401 to 476) ~ | 412 (409 to 497) ~ |
| read after a restart, 1: a second | 8706 (6910 to 9114) | 8681 (8525 to 9053) ~ | 7539 (6801 to 8204) ~ |
| read after a restart, 1: p50, us | 111 (108 to 137) | 112 (109 to 114) ~ | 127 (114 to 131) ~ |
| read after a restart, 1: p99, us | 151 (151 to 291) | 155 (148 to 161) ~ | 199 (195 to 692) ~ |
| read after a restart, 16: a second | 35091 (30824 to 36341) | 35672 (29993 to 36631) ~ | 30876 (30418 to 33554) ~ |
| read after a restart, 16: p50, us | 413 (411 to 465) | 413 (402 to 480) ~ | 473 (431 to 478) ~ |
| read after a restart, 16: p99, us | 1209 (863 to 1404) | 996 (902 to 1381) ~ | 1120 (1055 to 1292) ~ |
| index, MiB | 0.46 (0.45 to 0.46) | 0.92 (0.91 to 0.93) +102% | 2.48 (2.48 to 2.49) +446% |
| written to the drive for each write, KiB | 6.49 (6.49 to 6.51) | 6.79 (6.72 to 6.81) +5% | 7.91 (7.87 to 7.91) +22% |
| memory of the OSD, MiB | 94.8 (92.2 to 97.4) | 90.0 (89.7 to 91.6) -5% | 103 (103 to 114) +9% |
| the most memory it had, MiB | 145 (143 to 146) | 156 (156 to 158) +8% | 210 (208 to 213) +45% |

### Object names, values of 1048576 bytes, 400 entries, BlueStore, 64 MiB for metadata

| | 16 | 128 | 512 |
|---|---|---|---|
| new, 16 at once: a second | 1230 (971 to 1243) | 1259 (1065 to 1269) ~ | 1186 (1052 to 1282) ~ |
| new, 16 at once: p50, us | 11938 (11469 to 14819) | 11934 (11892 to 13649) ~ | 11929 (11347 to 13276) ~ |
| new, 16 at once: p99, us | 35409 (31687 to 39574) | 30161 (29504 to 34471) ~ | 37804 (30666 to 38586) ~ |
| written again, 1: a second | 1425 (1255 to 1608) | 1568 (1552 to 1596) ~ | 1466 (1371 to 1557) ~ |
| written again, 1: p50, us | 632 (610 to 677) | 610 (609 to 624) ~ | 642 (627 to 654) ~ |
| written again, 1: p99, us | 2346 (864 to 2679) | 1022 (899 to 1987) ~ | 1356 (821 to 2304) ~ |
| written again, 16: a second | 3199 (3153 to 3395) | 3315 (3241 to 3345) ~ | 3202 (3013 to 3258) ~ |
| written again, 16: p50, us | 4718 (4487 to 4724) | 4566 (4552 to 4617) ~ | 4768 (4670 to 5078) ~ |
| written again, 16: p99, us | 10939 (10039 to 13293) | 11804 (10742 to 12065) ~ | 11434 (10215 to 12461) ~ |
| read, 1: a second | 4972 (4638 to 5009) | 4376 (4304 to 5093) ~ | 4773 (4525 to 4932) ~ |
| read, 1: p50, us | 191 (190 to 198) | 207 (189 to 222) ~ | 199 (192 to 207) ~ |
| read, 1: p99, us | 300 (297 to 404) | 483 (255 to 529) ~ | 382 (373 to 446) ~ |
| read, 16: a second | 11562 (10604 to 11660) | 11063 (10771 to 11373) ~ | 11013 (10541 to 11102) ~ |
| read, 16: p50, us | 1200 (1158 to 1309) | 1197 (989 to 1252) ~ | 1012 (1012 to 1234) ~ |
| read, 16: p99, us | 5104 (4281 to 5710) | 4398 (3837 to 5667) ~ | 5757 (4575 to 6202) ~ |
| read after a restart, 1: a second | 1040 (1011 to 1069) | 1005 (938 to 1076) ~ | 1060 (987 to 1062) ~ |
| read after a restart, 1: p50, us | 937 (921 to 941) | 954 (922 to 971) ~ | 936 (933 to 958) ~ |
| read after a restart, 1: p99, us | 1539 (1199 to 2884) | 2148 (1136 to 2622) ~ | 1287 (1174 to 2527) ~ |
| read after a restart, 16: a second | 2451 (2377 to 2589) | 2443 (2227 to 2550) ~ | 2448 (2304 to 2543) ~ |
| read after a restart, 16: p50, us | 5298 (5129 to 5675) | 5967 (5252 to 6736) ~ | 5983 (5887 to 6274) +13% |
| read after a restart, 16: p99, us | 17826 (13976 to 18443) | 15864 (15145 to 16164) ~ | 13831 (13402 to 15796) ~ |
| index, MiB | 0.21 (0.20 to 0.21) | 0.35 (0.34 to 0.35) +69% | 0.93 (0.92 to 0.93) +351% |
| written to the drive for each write, KiB | 1029 (1029 to 1029) | 1029 (1029 to 1029) +0% | 1031 (1031 to 1032) +0% |
| memory of the OSD, MiB | 477 (475 to 477) | 478 (477 to 478) +0% | 477 (477 to 478) +0% |
| the most memory it had, MiB | 481 (480 to 481) | 482 (482 to 482) +0% | 483 (482 to 484) +0% |

### Omap keys, values of 100 bytes, 5000 entries, BlueStore, 64 MiB for metadata

| | 16 | 128, begin alike | 128, differ | 512, begin alike | 512, differ |
|---|---|---|---|---|---|
| new, 16 at once: a second | 28990 (28983 to 29310) | 28615 (28408 to 28646) -1% | 27975 (27501 to 28543) -4% | 27871 (27080 to 28039) -4% | 27674 (26332 to 28612) -5% |
| new, 16 at once: p50, us | 536 (532 to 536) | 546 (542 to 552) +2% | 545 (543 to 549) +2% | 554 (551 to 566) +3% | 549 (546 to 562) +3% |
| new, 16 at once: p99, us | 930 (914 to 990) | 934 (928 to 961) ~ | 1062 (974 to 1224) ~ | 1168 (1028 to 1200) +26% | 1147 (945 to 1239) ~ |
| written again, 1: a second | 8641 (8020 to 9109) | 8876 (6830 to 8903) ~ | 8747 (8672 to 8948) ~ | 8658 (8556 to 8779) ~ | 8311 (8063 to 8717) ~ |
| written again, 1: p50, us | 106 (103 to 106) | 105 (105 to 123) ~ | 105 (105 to 106) ~ | 107 (106 to 108) ~ | 107 (106 to 108) ~ |
| written again, 1: p99, us | 182 (155 to 255) | 165 (164 to 934) ~ | 167 (164 to 185) ~ | 174 (173 to 174) ~ | 180 (163 to 192) ~ |
| written again, 16: a second | 28829 (28390 to 29283) | 27456 (26163 to 28685) ~ | 28624 (27052 to 30015) ~ | 28361 (28314 to 28534) ~ | 26906 (25717 to 27774) -7% |
| written again, 16: p50, us | 537 (534 to 540) | 555 (540 to 567) +3% | 537 (524 to 565) ~ | 549 (544 to 552) +2% | 560 (546 to 569) +4% |
| written again, 16: p99, us | 953 (854 to 1020) | 1249 (928 to 2082) ~ | 958 (822 to 1238) ~ | 900 (859 to 930) ~ | 1730 (1274 to 2418) +82% |
| read, 1: a second | 24511 (23993 to 24568) | 24597 (22960 to 24973) ~ | 23972 (22976 to 24791) ~ | 21913 (20861 to 24423) ~ | 22873 (20854 to 24302) ~ |
| read, 1: p50, us | 38.8 (38.7 to 39.1) | 39.0 (38.5 to 39.6) ~ | 39.5 (38.9 to 39.6) ~ | 40.8 (39.1 to 44.8) ~ | 40.4 (39.4 to 44.3) +4% |
| read, 1: p99, us | 60.0 (57.1 to 61.7) | 59.3 (59.1 to 64.3) ~ | 62.3 (56.6 to 66.9) ~ | 67.2 (60.4 to 73.1) ~ | 69.3 (60.5 to 71.0) ~ |
| read, 16: a second | 92319 (87581 to 93666) | 90615 (85865 to 91176) ~ | 90422 (85849 to 92898) ~ | 89582 (86456 to 92225) ~ | 88813 (85555 to 92131) ~ |
| read, 16: p50, us | 155 (153 to 158) | 158 (155 to 158) ~ | 157 (152 to 165) ~ | 158 (154 to 164) ~ | 159 (157 to 159) ~ |
| read, 16: p99, us | 426 (422 to 512) | 437 (424 to 499) ~ | 453 (413 to 477) ~ | 456 (450 to 501) ~ | 442 (422 to 467) ~ |
| read after a restart, 1: a second | 21979 (21550 to 22369) | 21948 (21606 to 22041) ~ | 18983 (17768 to 20135) -14% | 20557 (14577 to 21750) ~ | 15090 (11883 to 15665) -31% |
| read after a restart, 1: p50, us | 41.3 (40.7 to 41.4) | 41.4 (38.6 to 41.4) ~ | 41.8 (41.2 to 43.3) ~ | 43.7 (40.5 to 52.0) ~ | 47.5 (45.3 to 60.7) +15% |
| read after a restart, 1: p99, us | 119 (108 to 130) | 112 (108 to 114) ~ | 135 (121 to 149) ~ | 111 (111 to 284) ~ | 129 (128 to 187) ~ |
| read after a restart, 16: a second | 91479 (86244 to 93761) | 89680 (72567 to 93357) ~ | 85010 (78694 to 94388) ~ | 84781 (76827 to 85787) -7% | 75232 (63612 to 87777) ~ |
| read after a restart, 16: p50, us | 137 (135 to 153) | 141 (140 to 142) ~ | 150 (138 to 161) ~ | 169 (165 to 174) +23% | 163 (149 to 172) ~ |
| read after a restart, 16: p99, us | 526 (521 to 538) | 565 (537 to 1020) ~ | 551 (524 to 1302) ~ | 473 (451 to 1102) ~ | 796 (491 to 1706) ~ |
| index, MiB | 0.51 (0.50 to 0.51) | 0.52 (0.51 to 0.52) ~ | 1.06 (1.05 to 1.06) +107% | 0.52 (0.52 to 0.52) +2% | 2.93 (2.92 to 2.93) +473% |
| written to the drive for each write, KiB | 2.50 (2.43 to 2.51) | 2.66 (2.46 to 2.69) ~ | 2.61 (2.60 to 2.64) +4% | 2.96 (2.96 to 2.98) +18% | 2.98 (2.97 to 3.02) +19% |
| memory of the OSD, MiB | 94.1 (77.2 to 94.3) | 74.4 (73.2 to 91.4) ~ | 75.8 (75.1 to 91.0) ~ | 74.7 (74.4 to 95.1) ~ | 77.2 (76.0 to 84.0) ~ |
| the most memory it had, MiB | 163 (161 to 164) | 163 (159 to 168) ~ | 165 (164 to 168) +1% | 180 (176 to 184) +10% | 177 (175 to 184) +9% |

### Omap keys, values of 100 bytes, 100000 entries, BlueStore, 64 MiB for metadata

| | 16 | 128, begin alike | 128, differ | 512, begin alike | 512, differ |
|---|---|---|---|---|---|
| new, 16 at once: a second | 27981 (27675 to 28445) | 27713 (26906 to 28654) ~ | 27426 (27070 to 28530) ~ | 27588 (26710 to 28552) ~ | 27419 (26839 to 27986) ~ |
| new, 16 at once: p50, us | 549 (545 to 552) | 559 (543 to 564) ~ | 557 (543 to 562) ~ | 564 (545 to 570) ~ | 558 (550 to 569) ~ |
| new, 16 at once: p99, us | 1183 (1040 to 1235) | 1054 (948 to 1491) ~ | 1156 (1052 to 1676) ~ | 972 (910 to 1490) ~ | 1249 (1154 to 1267) ~ |
| written again, 1: a second | 8909 (8732 to 8943) | 8892 (8503 to 9082) ~ | 8651 (8177 to 9310) ~ | 7690 (6216 to 9012) ~ | 8820 (8324 to 9268) ~ |
| written again, 1: p50, us | 104 (104 to 108) | 105 (105 to 108) ~ | 107 (103 to 109) ~ | 111 (106 to 125) ~ | 107 (104 to 108) ~ |
| written again, 1: p99, us | 157 (151 to 164) | 168 (156 to 190) ~ | 166 (145 to 210) ~ | 699 (152 to 1232) ~ | 161 (151 to 326) ~ |
| written again, 16: a second | 32450 (32289 to 33541) | 30756 (27800 to 31227) -5% | 29816 (28163 to 31556) -8% | 31508 (31025 to 31665) -3% | 31986 (29825 to 33025) ~ |
| written again, 16: p50, us | 471 (460 to 475) | 502 (497 to 519) +7% | 514 (492 to 540) +9% | 485 (484 to 490) +3% | 473 (471 to 502) ~ |
| written again, 16: p99, us | 885 (878 to 1079) | 947 (910 to 1919) ~ | 1076 (907 to 1278) ~ | 1015 (972 to 1104) ~ | 1062 (875 to 1186) ~ |
| read, 1: a second | 23374 (22221 to 24856) | 23491 (23233 to 24107) ~ | 21545 (19691 to 22080) -8% | 21406 (15009 to 21476) -8% | 12041 (11433 to 12192) -48% |
| read, 1: p50, us | 40.1 (38.9 to 41.6) | 39.5 (39.4 to 40.2) ~ | 40.9 (40.0 to 44.0) ~ | 41.1 (40.3 to 48.7) ~ | 95.5 (95.3 to 96.6) +138% |
| read, 1: p99, us | 63.5 (56.1 to 70.0) | 64.9 (60.9 to 67.8) ~ | 106 (105 to 120) +66% | 104 (104 to 140) +65% | 133 (129 to 139) +110% |
| read, 16: a second | 90472 (90286 to 91804) | 88020 (78220 to 90575) ~ | 83241 (81274 to 85989) -8% | 78365 (44480 to 78672) -13% | 60380 (58297 to 60521) -33% |
| read, 16: p50, us | 156 (155 to 156) | 158 (156 to 170) ~ | 170 (166 to 171) +9% | 182 (179 to 316) +16% | 251 (250 to 255) +61% |
| read, 16: p99, us | 446 (420 to 466) | 468 (430 to 608) ~ | 473 (465 to 511) ~ | 518 (514 to 1067) +16% | 568 (555 to 626) +27% |
| read after a restart, 1: a second | 19976 (14029 to 20157) | 18708 (17408 to 18812) ~ | 14899 (13605 to 15283) ~ | 13085 (10394 to 16116) ~ | 9696 (9679 to 10833) -51% |
| read after a restart, 1: p50, us | 40.1 (39.7 to 52.3) | 41.9 (41.8 to 42.7) ~ | 47.7 (46.2 to 57.8) ~ | 58.2 (45.8 to 95.6) ~ | 99.7 (97.7 to 107) +149% |
| read after a restart, 1: p99, us | 112 (109 to 165) | 123 (113 to 142) ~ | 126 (122 to 132) ~ | 146 (124 to 266) ~ | 152 (142 to 159) ~ |
| read after a restart, 16: a second | 86338 (86137 to 91198) | 88928 (87305 to 88957) ~ | 78113 (72756 to 78566) -10% | 78663 (40836 to 81656) -9% | 57422 (53472 to 59947) -33% |
| read after a restart, 16: p50, us | 156 (155 to 167) | 158 (155 to 163) ~ | 180 (165 to 183) ~ | 182 (175 to 330) +17% | 258 (255 to 283) +65% |
| read after a restart, 16: p99, us | 460 (460 to 550) | 481 (456 to 490) ~ | 595 (503 to 921) ~ | 515 (505 to 1435) ~ | 621 (559 to 645) +35% |
| index, MiB | 9.01 (8.97 to 9.02) | 9.12 (9.10 to 9.13) +1% | 20.0 (20.0 to 20.0) +122% | 9.21 (9.15 to 9.21) +2% | 55.6 (54.0 to 55.6) +517% |
| written to the drive for each write, KiB | 2.59 (2.55 to 2.61) | 2.66 (2.65 to 2.82) +3% | 2.69 (2.68 to 2.70) +4% | 3.01 (2.88 to 3.08) +17% | 3.12 (3.03 to 3.12) +20% |
| memory of the OSD, MiB | 163 (162 to 164) | 162 (161 to 164) ~ | 163 (162 to 165) ~ | 163 (163 to 176) ~ | 166 (165 to 168) +2% |
| the most memory it had, MiB | 262 (259 to 262) | 260 (257 to 261) ~ | 260 (259 to 263) ~ | 271 (268 to 274) +4% | 268 (262 to 269) +2% |

### Object names, values of 100 bytes, 100000 entries, BlueStore, 4 GiB in all

| | 16 | 512 |
|---|---|---|
| new, 16 at once: a second | 10860 (10512 to 10874) | 9869 (9863 to 10116) -9% |
| new, 16 at once: p50, us | 1411 (1409 to 1439) | 1546 (1510 to 1554) +10% |
| new, 16 at once: p99, us | 3102 (3053 to 3403) | 3368 (3285 to 3448) ~ |
| written again, 1: a second | 7376 (6697 to 7544) | 6833 (5622 to 7010) ~ |
| written again, 1: p50, us | 130 (124 to 137) | 136 (134 to 155) ~ |
| written again, 1: p99, us | 191 (189 to 305) | 214 (207 to 883) ~ |
| written again, 16: a second | 19711 (19140 to 19961) | 18066 (17889 to 20044) ~ |
| written again, 16: p50, us | 787 (778 to 811) | 835 (789 to 876) ~ |
| written again, 16: p99, us | 1346 (1337 to 1368) | 1471 (1225 to 2455) ~ |
| read, 1: a second | 23829 (23105 to 24016) | 21934 (17912 to 21955) -8% |
| read, 1: p50, us | 40.9 (40.6 to 41.2) | 43.7 (43.5 to 50.3) +7% |
| read, 1: p99, us | 58.1 (56.1 to 62.0) | 65.0 (63.8 to 87.8) +12% |
| read, 16: a second | 83301 (79530 to 84543) | 78785 (75699 to 80595) ~ |
| read, 16: p50, us | 171 (168 to 174) | 182 (180 to 185) +6% |
| read, 16: p99, us | 513 (474 to 577) | 515 (490 to 545) ~ |
| read after a restart, 1: a second | 6228 (5855 to 6419) | 5744 (4559 to 5804) -8% |
| read after a restart, 1: p50, us | 162 (159 to 167) | 168 (166 to 195) ~ |
| read after a restart, 1: p99, us | 225 (218 to 268) | 233 (231 to 1150) ~ |
| read after a restart, 16: a second | 34834 (34670 to 35930) | 27761 (27444 to 29937) -20% |
| read after a restart, 16: p50, us | 424 (416 to 429) | 534 (496 to 534) +26% |
| read after a restart, 16: p99, us | 1004 (950 to 1056) | 1285 (1191 to 1464) +28% |
| index, MiB | 20.9 (20.8 to 20.9) | 71.5 (65.5 to 75.0) +243% |
| written to the drive for each write, KiB | 10.6 (10.5 to 10.6) | 12.1 (12.1 to 12.2) +13% |
| memory of the OSD, MiB | 872 (871 to 873) | 1371 (1370 to 1372) +57% |
| the most memory it had, MiB | 1041 (1039 to 1045) | 1580 (1568 to 1597) +52% |

### Omap keys, values of 100 bytes, 100000 entries, BlueStore, 4 GiB in all

| | 16 | 512, differ |
|---|---|---|
| new, 16 at once: a second | 27611 (27096 to 29334) | 28239 (26946 to 28541) ~ |
| new, 16 at once: p50, us | 556 (532 to 565) | 549 (546 to 572) ~ |
| new, 16 at once: p99, us | 1186 (873 to 1252) | 940 (894 to 1156) ~ |
| written again, 1: a second | 9231 (8136 to 9541) | 9082 (8687 to 9256) ~ |
| written again, 1: p50, us | 103 (101 to 107) | 106 (104 to 109) ~ |
| written again, 1: p99, us | 150 (138 to 314) | 150 (146 to 167) ~ |
| written again, 16: a second | 32188 (31557 to 32594) | 32153 (31737 to 32374) ~ |
| written again, 16: p50, us | 474 (472 to 478) | 484 (479 to 491) +2% |
| written again, 16: p99, us | 1127 (925 to 1399) | 866 (865 to 867) -23% |
| read, 1: a second | 24107 (23472 to 24185) | 20060 (18787 to 23314) -17% |
| read, 1: p50, us | 39.6 (39.5 to 39.6) | 43.4 (40.9 to 46.5) +10% |
| read, 1: p99, us | 61.5 (60.6 to 64.5) | 79.4 (62.0 to 83.0) ~ |
| read, 16: a second | 93108 (80793 to 93779) | 84738 (84639 to 85100) ~ |
| read, 16: p50, us | 154 (154 to 168) | 168 (162 to 170) ~ |
| read, 16: p99, us | 424 (414 to 573) | 476 (458 to 480) ~ |
| read after a restart, 1: a second | 16662 (14830 to 19537) | 11302 (11117 to 11338) -32% |
| read after a restart, 1: p50, us | 46.8 (41.2 to 50.7) | 97.5 (97.3 to 98.1) +108% |
| read after a restart, 1: p99, us | 126 (115 to 154) | 132 (129 to 137) ~ |
| read after a restart, 16: a second | 85954 (83830 to 89841) | 73762 (67808 to 75180) -14% |
| read after a restart, 16: p50, us | 166 (155 to 166) | 189 (186 to 202) +14% |
| read after a restart, 16: p99, us | 465 (444 to 499) | 578 (538 to 720) +24% |
| index, MiB | 9.02 (8.96 to 9.03) | 56.6 (55.6 to 57.4) +527% |
| written to the drive for each write, KiB | 2.60 (2.53 to 2.60) | 3.04 (3.02 to 3.08) +17% |
| memory of the OSD, MiB | 174 (174 to 177) | 230 (229 to 230) +32% |
| the most memory it had, MiB | 273 (268 to 274) | 342 (341 to 344) +25% |

