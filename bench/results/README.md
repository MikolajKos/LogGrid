# Wyniki pomiarów

Każdy eksperyment ma własny katalog. Wiersz w pliku CSV to jeden przebieg `bench/kill_worker.py`, z commitem, zbiorem danych i konfiguracją. Pomiary do 1.12.2026 (rano) pochodzą z laptopa (AMD Ryzen AI 9 HX 370, WSL2, Docker Desktop), późniejsze z desktopa z Linuksem (Intel i5 10. gen., 16 GB RAM, dane na SATA SSD). Liczby służą do porównań względnych w obrębie jednej maszyny; wyników z różnych maszyn nie porównuj ze sobą.

| Katalog | Co sprawdzano | Obliczenie i dane | Główny wynik |
|---|---|---|---|
| [`2026-11-10_kill-regex`](2026-11-10_kill-regex/) | Odzyskiwanie zadań po `kill -9` workera | wyszukiwanie regexem, 1,5–1,9 GB logów, wynik porównany z `grep -c` | 73 ważne przebiegi z awarią, wszystkie z pełnym wynikiem. Szczegóły w `raport_2026-11-10.md` |
| [`2026-11-17_worker-threads`](2026-11-17_worker-threads/) | Wpływ limitu CPU i liczby wątków workera (`LOGGRID_WORKER_THREADS`) | wyszukiwanie regexem, 1,5 GB logów | z limitem 2 CPU awaria jest widoczna w czasie (ok. 12,4 s → 17,7 s); 1 wątek na 2 CPU ok. 1,8× wolniej niż 2 wątki |
| [`2026-12-01_tellg`](2026-12-01_tellg/) | Statystyki telemetryczne przed i po usunięciu `tellg()` z pętli `FileProcessor` | `count`, `sum`, `min`, `max` kanału 60 ESA-ADB (`ch60.csv`, 608 MB), porównane z `tools/reference/ref.py` | przed zmianą: 2,85 s bez awarii, +11/35/59% przy zabiciu po 75/50/25% chunków; `tellg()` z `lseek` ok. 21% próbek profilu |
| [`2026-12-01_nodelay`](2026-12-01_nodelay/) | Wpływ `TCP_NODELAY` i zmiany `tellg()` na Linuksie | statystyki telemetryczne, `ch60x8.csv` (4965 MB), porównane z referencją | z `TCP_NODELAY` i bez `tellg()`: 2,35 s; bez `TCP_NODELAY` czas dwumodalny (4,1–4,3 s lub 25,6–26,8 s); stary odczyt `tellg()` z `TCP_NODELAY`: 7,99 s |

## 2026-11-10_kill-regex

| Plik | Konfiguracja |
|---|---|
| `kill_unoptimized.csv` | obrazy bez optymalizacji, 1,5 GB, 2 workery, zabicie po 5–95% chunków |
| `kill_O3_trial.csv` | pierwszy przebieg z obrazami w trybie Release |
| `kill_O3_series1.csv`, `kill_O3_series2.csv` | obrazy w trybie Release, 1,9 GB, 2 workery, zabicie po 5–95% chunków |
| `kill_O3_workers_cpus.csv` | różna liczba workerów i limit CPU |
| `raport_2026-11-10.md` | raport dla promotora |

## 2026-11-17_worker-threads

Dwa workery, zbiór `killtest` (1,5 GB).

| Plik | Limit CPU | Wątki na workera |
|---|---|---|
| `trial_2cpu_2threads.csv` | 2 | 2 (próba z 15.11) |
| `no_limit_auto_threads.csv` | brak | auto (23) |
| `2cpu_2threads.csv` | 2 | 2; jeden wiersz ERROR: brak sieci przy budowaniu obrazu |
| `2cpu_1thread.csv` | 2 | 1 |
| `2cpu_4threads.csv` | 2 | 4 |

## 2026-12-01_tellg

Dwa workery × 2 CPU × 2 wątki, `ch60.csv`. Pierwszy przebieg każdej serii (`before_series1.csv`, `before_series2.csv`) to rozgrzewka i nie wchodzi do średnich.

| Plik | Zawartość |
|---|---|
| `before_timing.csv` | przebiegi bez awarii, przed zmianą |
| `before_series1.csv`, `before_series2.csv` | po 5 powtórzeń: bez awarii i zabicie po 25/50/75% chunków, przed zmianą |
| `kill_worker_before.svg` | średni czas ± odchylenie standardowe (`bench/plot_kill_worker.py`) |
| `perf_before.txt`, `.svg`, `.png` | profil `profile_chunk` przed zmianą (`bench/plot_profile.py`); `perf_before.data` nie jest w repo |
| `after_x8_linux.csv` | po zmianie, desktop z Linuksem, `ch60x8.csv`, bez `TCP_NODELAY`: bez awarii i zabicie po 25/50/75% chunków; czasy dwumodalne, wyjaśnienie w `2026-12-01_nodelay` |

Pliki `before_*` i `perf_before.*` pochodzą z laptopa i nie są porównywalne z `after_x8_linux.csv` z desktopu. Porównanie przed i po zmianie `tellg()` na jednej maszynie jest w `2026-12-01_nodelay`.

## 2026-12-01_nodelay

Desktop z Linuksem, `ch60x8.csv` (4965 MB, 117 115 280 rekordów), 2 workery × 2 CPU × 2 wątki. W każdej serii pierwszy przebieg (dane spoza pamięci podręcznej) jest odrzucony, zostaje 10.

| Plik | Odczyt | `TCP_NODELAY` | Commit | Czas bez awarii |
|---|---|---|---|---|
| `no_nodelay_no_kill_x8_linux.csv` | pozycja liczona | nie | `aac5a2f` | 4,1–4,3 s (6×) lub 25,6–26,8 s (4×) |
| `before_tellg_no_kill_x8_linux.csv` | `tellg()` po każdej linii | tak | `ce61487`* | 7,99 s ± 0,07 s |
| `after_tellg_no_kill_x8_linux.csv` | pozycja liczona | tak | `dda080d` | 2,35 s ± 0,04 s |

\* Gałąź tymczasowa: commit sprzed zmiany `tellg()` z dołożonym `TCP_NODELAY`; nie ma go w historii `main`.

Bez `TCP_NODELAY` czas sesji jest dwumodalny, więc średnia nie ma sensu; podane są oba zakresy z liczbą przebiegów. `TCP_NODELAY` usuwa tryb wolny (odchylenie standardowe z 11,5 s do 0,04 s) i skraca też tryb szybki z ok. 4,2 s do 2,35 s.

| Plik | Zawartość |
|---|---|
| `kill_x8_linux.csv` | 2 serie, `dda080d`: bez awarii i zabicie workera po 25/50/75% chunków; z awarią 3,79 / 3,24 / 2,78 s (n = 10 każdy) |
| `profile_chunk_before.txt`, `profile_chunk_after.txt` | czas jednego wątku (`profile_chunk`, build RelWithDebInfo) przed i po zmianie `tellg()`: 24,59 s → 9,16 s (ok. 2,7×) |
| `perf_before_linux.svg`, `perf_after_linux.svg` | profil `perf` w jednym wątku: `tellg()` z `lseek` 56% próbek przed zmianą, 0% po (`bench/plot_profile.py`); pliki `perf.data` nie są w repo |
