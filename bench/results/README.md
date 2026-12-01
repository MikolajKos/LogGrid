# Wyniki pomiarów

Każdy eksperyment ma własny katalog. Wiersz w pliku CSV to jeden przebieg `bench/kill_worker.py`, z commitem, zbiorem danych i konfiguracją. Wszystkie pomiary pochodzą z jednego laptopa (AMD Ryzen AI 9 HX 370, WSL2, Docker Desktop), więc liczby służą do porównań względnych.

| Katalog | Co sprawdzano | Obliczenie i dane | Główny wynik |
|---|---|---|---|
| [`2026-11-10_kill-regex`](2026-11-10_kill-regex/) | Odzyskiwanie zadań po `kill -9` workera | wyszukiwanie regexem, 1,5–1,9 GB logów, wynik porównany z `grep -c` | 73 ważne przebiegi z awarią, wszystkie z pełnym wynikiem. Szczegóły w `raport_2026-11-10.md` |
| [`2026-11-17_worker-threads`](2026-11-17_worker-threads/) | Wpływ limitu CPU i liczby wątków workera (`LOGGRID_WORKER_THREADS`) | wyszukiwanie regexem, 1,5 GB logów | z limitem 2 CPU awaria jest widoczna w czasie (ok. 12,4 s → 17,7 s); 1 wątek na 2 CPU ok. 1,8× wolniej niż 2 wątki |
| [`2026-12-01_tellg`](2026-12-01_tellg/) | Statystyki telemetryczne przed i po usunięciu `tellg()` z pętli `FileProcessor` | `count`, `sum`, `min`, `max` kanału 60 ESA-ADB (`ch60.csv`, 608 MB), porównane z `tools/reference/ref.py` | przed zmianą: 2,85 s bez awarii, +11/35/59% przy zabiciu po 75/50/25% chunków; `tellg()` z `lseek` ok. 21% próbek profilu |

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

Dwa workery × 2 CPU × 2 wątki, `ch60.csv`. Pierwszy przebieg `before_series1.csv` to rozgrzewka i nie wchodzi do średnich.

| Plik | Zawartość |
|---|---|
| `before_timing.csv` | przebiegi bez awarii, przed zmianą |
| `before_series1.csv`, `before_series2.csv` | po 5 powtórzeń: bez awarii i zabicie po 25/50/75% chunków, przed zmianą |
| `kill_worker_before.svg` | średni czas ± odchylenie standardowe (`bench/plot_kill_worker.py`) |
| `perf_before.txt`, `.svg`, `.png` | profil `profile_chunk` przed zmianą (`bench/plot_profile.py`); `perf_before.data` nie jest w repo |

Serie po zmianie zapisuj w tym samym katalogu, np. `--csv bench/results/2026-12-01_tellg/after_series1.csv`.
