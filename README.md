# Wysoka dostępność i odtwarzanie po awarii w chmurze publicznej: środowisko badawcze i narzędzia pomiarowe

*Research environment and measurement tools for an engineering thesis on high availability and disaster recovery in a public cloud. The repository contains the infrastructure description (Terraform), a small test application and the tools used to trigger failures and measure their effects. Documentation and code comments are in Polish.*

Repozytorium zawiera kod środowiska badawczego i narzędzi pomiarowych z pracy inżynierskiej o mechanizmach wysokiej dostępności i odtwarzania po awarii w chmurze publicznej. Praca opisuje ten kod w Rozdziale 3, a wyniki pomiarów i sposób ich opracowania w Rozdziale 4. Kod tworzy środowisko w chmurze Hetzner Cloud, a pomiar przekierowania przez DNS korzysta z usługi Cloudflare.

## Co tu jest

| Katalog | Zawartość | Część pracy |
| --- | --- | --- |
| `app/` | aplikacja testowa (FastAPI) ze ścieżkami `/health`, `/ready`, `/api/info`, `/api/read` i `/api/write` | Podrozdział 3.5 |
| `infra/` | opis infrastruktury w Terraformie i szablony konfiguracji serwerów | Podrozdziały 3.3–3.8 |
| `monitoring/` | Prometheus, blackbox-exporter i Grafana na serwerze pomiarowym | Podrozdział 3.8 |
| `scripts/` | skrypty uruchamiane z komputera lokalnego: wgranie narzędzi i aplikacji, uruchamianie pomiarów, pobranie wyników, eksperyment E5, połączenie z wybranym serwerem, odczyt sprzętu serwerów i tunel do monitorowania | Podrozdziały 3.4 i 3.8 |
| `tools/` | narzędzia pomiarowe działające na serwerze pomiarowym | Podrozdział 3.8 |

Repozytorium nie zawiera wyników pomiarów ani kodu, który przetwarza je na tabele, rysunki i liczby pracy. Nie zawiera też pliku `infra/terraform.tfvars` z danymi dostępowymi.

## Budowa środowiska w skrócie

- **Region główny** (lokalizacja `nbg1`): usługa równoważąca obciążenie i serwery `s1`, `s2`, `s3` z aplikacją (konfiguracja 1). W konfiguracji 2 na tych samych serwerach działają także PostgreSQL, Patroni, etcd i HAProxy.
- **Serwer pomiarowy** (lokalizacja `fsn1`): narzędzia pomiarowe, Prometheus i Grafana. Serwer leży poza regionem głównym, żeby działał także w czasie awarii tego regionu.
- **Konfiguracja 3**: konfiguracja 2 oraz ciągła archiwizacja dziennika i kopie zapasowe, wykonywane programem WAL-G do magazynu obiektowego. Serwer `pitr` służy w eksperymencie E12 do odtworzenia do wybranej chwili. Serwer `dr1` w regionie zapasowym (lokalizacja `hel1`) jest ciepłą rezerwą w eksperymencie E13 i w pomiarze przekierowania przez DNS. Program sterujący (`tools/experiment.py`) sam tworzy w eksperymencie E14 nowy serwer w regionie zapasowym.
- **Pomiar przekierowania przez DNS**: rekordy w strefie Cloudflare, przełączane przez `tools/dnsexp.py`.

Plik `infra/main.tf` opisuje zasoby. Ustawienia środowiska są zmiennymi Terraforma: plik `infra/variables.tf` zawiera zmienne i ich wartości domyślne, a własne wartości wpisuje się w pliku `infra/terraform.tfvars` (wzór: `infra/terraform.tfvars.example`).

Zmienne w `infra/terraform.tfvars` włączają konfiguracje i dodatkowe serwery:

- konfiguracja 1 nie wymaga żadnej z nich;
- zmienna `enable_db` włącza konfigurację 2;
- zmienne `enable_db` i `enable_backup` razem z danymi zasobnika włączają konfigurację 3;
- zmienna `enable_pitr` dodaje serwer `pitr`, a zmienna `enable_dr` serwer `dr1`; obie wymagają `enable_backup`;
- zmienna `enable_dns` włącza pomiar przekierowania przez DNS i wymaga `enable_dr` oraz tokenu Cloudflare.

Zmiana zmiennych, plików w `app/` albo szablonów w `infra/templates/` na działającym środowisku może utworzyć serwery od nowa, z utratą ich danych. Polecenie `terraform -chdir=infra plan` wypisuje przedtem zakres zmian. Zmiana zmiennych `patroni_*` albo `walg_archive_timeout` także tworzy od nowa serwery `s1`, `s2` i `s3`, dlatego ustawienia bazy danych w eksperymentach E9 i E13 zmienia się poleceniem `patronictl` na działającym systemie (uwagi pod tabelą eksperymentów).

## Ostrzeżenia

- **Uruchomienie tworzy płatne zasoby u dostawcy.**
- **Środowisko jest badawcze i krótkotrwałe**, dlatego ma uproszczenia:
  - dostęp przez SSH jest domyślnie otwarty dla wszystkich adresów; zmienna `admin_cidrs` ogranicza go do podanych adresów;
  - skrypty i serwer pomiarowy nie sprawdzają kluczy serwerów przy połączeniach SSH, bo adresy serwerów zmieniają się przy każdym utworzeniu serwera od nowa;
  - ruch do usługi równoważącej obciążenie idzie przez HTTP, a aplikacja testowa nie wymaga uwierzytelnienia, więc każdy może przez nią zapisywać do bazy danych;
  - zmienna `enable_dns` otwiera dla wszystkich adresów także port 80 serwera `dr1` i serwera tworzonego w eksperymencie E14;
  - aplikacja testowa działa z uprawnieniami użytkownika `root`;
  - usługi wewnętrzne (etcd, interfejs programu Patroni, Prometheus) nie wymagają uwierzytelnienia, a przed połączeniami z Internetu chroni je zapora;
  - dane dostępowe (hasła bazy danych i Grafany, klucz SSH serwera pomiarowego, klucze zasobnika, token API projektu) są zapisane w ustawieniach przekazywanych serwerom przy tworzeniu i w plikach na serwerach. Część z nich jest zapisana także w stanie Terraforma. Projekt u dostawcy powinien dlatego być osobny i usunięty po badaniach;
  - token Cloudflare jest zapisany w stanie Terraforma i na serwerze pomiarowym. Usunięcie projektu u dostawcy chmury nie unieważnia tego tokenu, więc po pomiarach trzeba go unieważnić w panelu Cloudflare;
  - pakiety systemu (PostgreSQL 16, Patroni, etcd, HAProxy) są instalowane bez podania dokładnej wersji, więc serwer dostaje wydania dostępne w dniu utworzenia; wersje użyte w pomiarach podaje praca w Podrozdziale 3.3.
- **Narzędzia pomiarowe wywołują awarie i zmieniają ustawienia.** Wyłączają i tworzą serwery, przerywają połączenia sieciowe, zmieniają ustawienia usługi równoważącej obciążenie i bazy danych oraz rekordy DNS, a także usuwają wiersze tabeli zapisów pomiarowych w bazie danych. Narzędzia należy uruchamiać tylko na środowisku utworzonym z tego kodu.

## Uruchomienie środowiska

Potrzebne są (zmienne podane w nawiasach wpisuje się w pliku `infra/terraform.tfvars`):

- konto w Hetzner Cloud z osobnym projektem i tokenem API z prawem zapisu (zmienna `hcloud_token`);
- Linux albo WSL z powłoką Bash, Terraform w wersji 1.6 albo nowszej oraz programy `ssh`, `scp`, `rsync` i `jq`; do eksperymentu E5 także Python 3 i git;
- klucz SSH (domyślnie `~/.ssh/id_ed25519.pub`; inną ścieżkę podaje zmienna `ssh_public_key_path`);
- w konfiguracji 3: prywatny zasobnik (ang. bucket) w magazynie obiektowym Hetznera w lokalizacji podanej w zmiennej `s3_location` i klucze dostępu; zasobnik i klucze tworzy się ręcznie (zmienne `s3_bucket`, `s3_access_key`, `s3_secret_key`);
- do pomiaru przekierowania przez DNS: strefa DNS w Cloudflare (domena dodana do konta), której nazwę podaje zmienna `dns_zone`, i token API z uprawnieniami Zone:Read i DNS:Edit dla tej strefy (zmienna `cloudflare_api_token`). Serwery odpowiadają tylko przez HTTP, więc strefa wymaga trybu SSL/TLS „Flexible”. Polecenie `dnsexp setup` z części „Eksperymenty i polecenia” wykonuje próbę ruchu przez Cloudflare i przy błędach podpowiada, które ustawienia strefy zmienić. Ustawienia te dotyczą całej strefy, dlatego należy użyć osobnej domeny bez innych usług.

Kolejność:

1. Plik `infra/terraform.tfvars.example` trzeba skopiować do `infra/terraform.tfvars` i uzupełnić.
2. Kolejno wykonuje się `terraform -chdir=infra init`, `terraform -chdir=infra plan` i `terraform -chdir=infra apply`.
3. `./scripts/push-tools.sh` wgrywa narzędzia pomiarowe na serwer pomiarowy. Skrypt wgrywa także dane potrzebne w eksperymencie E14 (przy `enable_dr`) i w pomiarze przekierowania przez DNS (przy `enable_dns`), dlatego trzeba go wykonać ponownie po każdym `terraform apply`, który zmienił środowisko.
4. `./scripts/lab.sh status` sprawdza stan systemu, a `./scripts/lab.sh run app-stop --reps 3` wykonuje trzy przebiegi.
5. `./scripts/pull-results.sh` pobiera wyniki. Trzeba to zrobić przed usunięciem środowiska.
6. Przed usunięciem środowiska `./scripts/lab.sh restore --cleanup` usuwa serwer pozostały po przerwanym przebiegu E14, a `./scripts/dnsexp.sh cleanup` usuwa rekordy DNS utworzone w pomiarze przekierowania przez DNS. Polecenie `terraform -chdir=infra destroy` usuwa potem zasoby objęte opisem. Zasobnik z kopiami zapasowymi i jego klucze dostępu zostają po tym poleceniu; trzeba je usunąć ręcznie.

Długie serie lepiej uruchamiać w programie tmux na serwerze pomiarowym, bo zerwanie połączenia SSH przerywa serię w trakcie wywołanej awarii. `terraform -chdir=infra output -raw ssh_ops` wypisuje polecenie logowania na serwer pomiarowy, a polecenia `lab` i `dnsexp` wpisuje się tam bezpośrednio. Grafana i Prometheus są dostępne przez tunel: `./scripts/tunnel.sh`.

## Eksperymenty i polecenia

Polecenia `lab` i `dnsexp` działają na serwerze pomiarowym. Skrypty `scripts/lab.sh` i `scripts/dnsexp.sh` uruchamiają je z komputera lokalnego. Tabela podaje wywołanie każdego eksperymentu z liczbą powtórzeń i ustawieniami opisanymi w pracy. Rozdział 4 pracy opisuje przebieg i wyniki eksperymentów.

| Eksperyment | Konfiguracja | Polecenie |
| --- | --- | --- |
| E1 i E2 | 1 | `lab run app-stop app-crash app-freeze node-poweroff --reps 10 --target s2` |
| E3 | 1 | `lab run node-isolate --reps 5 --target s2` |
| E4 | 1 | `lab lb run app-freeze --reps 5 --target s2` oraz `lab lb run app-crash --settings 3/2,5/1,5/2 --reps 3 --target s2` |
| E5 | 1 oraz 3 z serwerami `pitr` i `dr1` | `scripts/e5-series.sh 5`, trzy wywołania (uwaga pod tabelą) |
| E6 i E11 | 2 | `lab run db-switchover dcs-quorum-loss --reps 5` |
| E7 i E8 | 2 | `lab run db-stop db-kill db-poweroff db-isolate --reps 10` |
| E9 | 2 | `lab run db-kill --reps 5 --observe 90`, trzy wywołania: przy czasie ważności blokady 20, 45 i 60 s (uwaga pod tabelą) |
| E10 | 2 | `lab repl latency --reps 5`, `lab repl loss --reps 5`, `lab repl stall --settings sync:hard --reps 5` i `lab repl stall --settings sync:graceful,async:hard --reps 3` |
| E12 | 3 z serwerem `pitr` | `lab pitr --reps 3` |
| E13 | 3 z serwerem `dr1` | `lab dr --reps 5`, dwa wywołania: przy `archive_timeout` 60 s i 10 s (uwaga pod tabelą) |
| E14 | 3 z `enable_dr` | `lab restore --reps 3` i `lab restore --reps 7` (uwaga pod tabelą) |
| pomiar przekierowania przez DNS | 3 z serwerem `dr1` i `enable_dns` | `dnsexp setup`, `dnsexp proxied --reps 10 --max 300 --jitter 120`, `dnsexp dnsonly --reps 5`, osiem wywołań `dnsexp proxied --outage a --reps 1 --max 300 --jitter 120` i `dnsexp cleanup` (uwaga pod tabelą) |

Uwagi do tabeli:

- **Kilka scenariuszy w jednym poleceniu.** Polecenie `lab run` z kilkoma scenariuszami wykonuje w każdym powtórzeniu wszystkie te scenariusze, w losowej kolejności. Niektóre wiersze tabeli obejmują dlatego dwa eksperymenty.
- **E1–E4.** Scenariusze tych eksperymentów mają w kodzie domyślny cel `s1`. W pracy celem jest serwer `s2`, stąd opcja `--target s2`.
- **E5.** Jedno wywołanie `scripts/e5-series.sh 5` wykonuje serię pięciu pomiarów w konfiguracji zapisanej w `infra/terraform.tfvars`. Praca obejmuje trzy serie: dwa takie same wywołania w konfiguracji 1 i jedno w konfiguracji 3 z serwerami `pitr` i `dr1`. Seria wymaga pustego stanu Terraforma, bo sama tworzy i usuwa środowisko; przedtem wystarczy `terraform -chdir=infra init`. Wyniki zapisuje w katalogu `results/e5/` na komputerze lokalnym. Skrypt `scripts/e5.sh` wykonuje pojedynczy pomiar razem z `terraform apply` bez pytania o zgodę, a skrypt serii wykonuje po każdym pomiarze `terraform destroy`. Opcja `--keep-last` (`scripts/e5-series.sh 5 --keep-last`) zostawia środowisko po ostatnim pomiarze. Seria zatrzymuje się po błędzie i zostawia środowisko, które usuwa się wtedy poleceniem `terraform -chdir=infra destroy`.
- **E9.** Czas ważności blokady (`ttl`) jest ustawieniem całego klastra i zmienia się go przed każdą serią poleceniem wykonanym na serwerze bazy danych. Pierwsza seria, polecenie z komputera lokalnego: `./scripts/node.sh s1 'patronictl -c /etc/patroni/config.yml edit-config -s ttl=20 -s retry_timeout=5 --force'`. W kolejnych seriach to samo polecenie ma `ttl=45`, a potem `ttl=60`, w obu przy `retry_timeout=10`. Limit czasu ponawiania operacji (`retry_timeout`) wynosi przy `ttl=20` tylko 5 s, bo obowiązuje warunek `loop_wait + 2*retry_timeout <= ttl`. Po ostatniej serii trzeba tym samym poleceniem przywrócić wartości wyjściowe (`ttl=30`, `retry_timeout=10`). Program sterujący tych zmian nie wykonuje.
- **E13.** Pierwsza seria korzysta z wartości wyjściowej parametru `archive_timeout`, równej 60 s (zmienna `walg_archive_timeout`). Przed drugą serią wartość zmienia się na serwerze bazy danych, tak jak w E9: `./scripts/node.sh s1 'patronictl -c /etc/patroni/config.yml edit-config -s postgresql.parameters.archive_timeout=10 --force'`. Po drugiej serii trzeba tym samym poleceniem przywrócić 60 s, bo w pracy eksperyment E14 ma tę wartość.
- **E14.** Program sterujący tworzy w tym eksperymencie nowy serwer w regionie zapasowym. Terraform przygotowuje parametry tego serwera przy `enable_dr`, a `scripts/push-tools.sh` wgrywa je na serwer pomiarowy. Skrypt `tools/e14host.sh` odczytuje model procesora nowego serwera; praca korzysta z tego odczytu w siedmiu przebiegach (wywołanie z `--reps 7`). Skrypt kopiuje się ręcznie na serwer pomiarowy (do katalogu `/root`) i uruchamia w osobnym oknie programu tmux przed `lab restore`. Polecenie uruchomienia jest w komentarzu na początku skryptu.
- **Pomiar przekierowania przez DNS.** `dnsexp setup` tworzy rekordy, a `dnsexp cleanup` je usuwa. W tabeli wyników w pracy `dnsexp dnsonly` (zwykły rekord) odpowiada części (a), `dnsexp proxied` (rekord wskazujący odwrotny serwer pośredniczący) części (b), a `dnsexp proxied --outage a` części (c). Opcja `--outage a` wyłącza publiczny interfejs usługi równoważącej obciążenie w regionie głównym (w kodzie region A), zanim program zmieni rekord, i włącza go po osiągnięciu stanu ustalonego. Okres bez żądań przed pomiarem w `dnsexp proxied` (opcja `--quiet`; z `--outage a` domyślnie 125 s, bez niej 0 s) poprzedza tylko pierwszy przebieg serii, dlatego przebiegi z odłączeniem wywołuje się pojedynczo (`--reps 1`). Po takim przebiegu rekord wskazuje region zapasowy, więc przed następnym przebiegiem z odłączeniem trzeba przełączyć rekord z powrotem na region główny. Służy do tego polecenie `dnsexp proxied --reps 1 --max 600 --jitter 0 --http-timeout 30 --stable 40`, wykonywane pomiędzy kolejnymi przebiegami z odłączeniem (siedem razy). Przebiegi powrotne nie należą do wyników.
- **Polecenia pomocnicze.** `lab list` wypisuje scenariusze dla polecenia `lab run`, `lab --help` wypisuje dostępne polecenia, a `lab run --help` opcje polecenia `lab run`. Narzędzia pomiarowe mają też polecenia pomocnicze, na przykład zapis warunków pomiaru (`lab env`), odczyt sprzętu serwerów (`scripts/sprzet.sh`) i ręczne wywołanie pojedynczego zdarzenia (`lab inject` z nazwą scenariusza).
- **Przerwana seria.** Po przerwanej serii w systemie może pozostać wywołana awaria albo zmienione ustawienie. `lab status` wypisuje stan systemu razem z pozostałościami po seriach polecenia `lab`, a `dnsexp status` stan publicznego interfejsu usługi równoważącej obciążenie i rekordów DNS. `lab recover` z nazwą scenariusza i opcją `--target` wykonuje krok naprawy tego scenariusza, na przykład włącza wyłączony serwer albo zatrzymaną usługę. `lab lb restore` przywraca ustawienia sprawdzania stanu zmienione w E4, a `lab repl clear` usuwa opóźnienie sieci i przywraca replikację asynchroniczną po E10. `lab recover node-poweroff --target s1,s2,s3` włącza serwery regionu głównego po przerwanym E13 albo E14, a `lab restore --cleanup` usuwa serwer pozostały po E14. `dnsexp cleanup` włącza publiczny interfejs usługi równoważącej obciążenie i usuwa rekordy DNS. Ustawienia zmienione w E9 i E13 przywraca się poleceniami z uwag do tych eksperymentów.

## Słowniczek: nazwa w pracy i nazwa w kodzie

Nazwy w kodzie pochodzą z czasu budowy środowiska.

| W pracy | W kodzie |
| --- | --- |
| konfiguracja 1, 2, 3 | „etap 1, 2, 3” w komentarzach i komunikatach |
| serwer pomiarowy | `ops` (`infra/templates/ops.yaml.tftpl`) |
| region główny, region zapasowy | region A, region B |
| usługa równoważąca obciążenie | LB (zasób `hcloud_load_balancer` w `infra/main.tf`) |
| usługa koordynacji | etcd, w komentarzach także DCS |
| serwer główny i serwery zapasowe bazy danych | lider i repliki (nazwy z programu Patroni) |
| generator żądań | `tools/prober.py`, w komentarzach „prober” |
| program sterujący | `tools/experiment.py`, w komentarzach „runner”; na serwerze pomiarowym polecenie `lab` |
| program odpytujący | klasa `Observer` w `tools/experiment.py`, w komentarzach „obserwator”; nie ma własnego pliku, działa jako wątek programu sterującego |
| program przeprowadzający pomiar przekierowania przez DNS | `tools/dnsexp.py`; na serwerze pomiarowym polecenie `dnsexp`; w komentarzach i w tekście pomocy także „wariant A E13”, katalog wyników `e13-dns` |
| zdarzenie wywoływane w eksperymentach E1–E4, E6–E9 i E11 | scenariusz poleceń `lab run` i `lab lb run` (lista: `lab list`) |
| skrypt użyty w eksperymencie E5 | `scripts/e5.sh`; seria pomiarów: `scripts/e5-series.sh` |
| sprawdzanie stanu serwerów | „health check” |
| czas ważności blokady | TTL (zmienna `patroni_ttl`) |
| odtworzenie do wybranej chwili | PITR; serwer `pitr`, `infra/templates/pitr-restore.sh.tftpl` |
| ciepła rezerwa | serwer `dr1`; `infra/templates/dr-standby.sh.tftpl`, `infra/templates/dr-promote.sh` |

## Wersja kodu

Repozytorium zawiera ostatnią wersję kodu, z 27.10.2026. Większość eksperymentów wykonałem wcześniejszymi wersjami tych samych programów, ponieważ rozbudowywałem je pomiędzy sesjami pomiarów o kolejne eksperymenty. Kopie tych wersji przechowuję razem z wynikami pomiarów i z sumami kontrolnymi plików.

Pliki kodu są takie same jak w wersji z 27.10.2026, z jednym wyjątkiem: nazwę domeny użytej w pomiarze przekierowania przez DNS zastępuje `example.com` w 5 miejscach 3 plików (`infra/variables.tf`, `infra/terraform.tfvars.example`, `tools/dnsexp.py`). Pliki `README.md`, `LICENSE` i `.gitignore` powstały przy publikacji.

Komentarze i komunikaty w kodzie używają nazw z czasu budowy środowiska (słowniczek wyżej) i odwołują się do dat sesji pomiarów. Pięć plików wymienia w komentarzach i komunikatach skrypt `analyze.py`. Skrypt powstawał razem z pomiarami i służył do bieżącej oceny wyników; nie należy do repozytorium, a narzędzia pomiarowe go nie wywołują.

## Narzędzia AI

Narzędzia generatywnej sztucznej inteligencji (modele Claude firmy Anthropic) wspomagały pisanie i testowanie kodu. Projekt systemu i plan badań są moje, a działanie kodu sprawdzałem na uruchomionym środowisku. Nota na końcu Rozdziału 5 pracy podaje zakres użycia tych narzędzi w całej pracy.

## Licencja

Kod jest udostępniony na licencji MIT. Treść licencji jest w pliku `LICENSE`.
