# Zadanie3AkwizycjaDanych

# Budowanie projektu

Przed uruchomieniem programu należy wykonać następujące komendy:

```
git clone --depth 1 --filter=blob:none --sparse https://github.com/github/advisory-database.git
cd advisory-database
git sparse-checkout set advisories/github-reviewed

```

Służą one do pobrania bazy danych z https://github.com/github/advisory-database/tree/main

Następnie

```
uv run Zadanie3

```

Należy upewnić się czy antywirus w komputerze nie blokuje folderu advisory-database 