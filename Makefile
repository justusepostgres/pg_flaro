PG_CONFIG ?= pg_config
FEATURES ?=
PG_MAJOR ?= $(shell $(PG_CONFIG) --version 2>/dev/null | sed -nE 's/^PostgreSQL ([0-9]+).*/\1/p')
COMMA := ,
CARGO_FEATURES := pg$(PG_MAJOR)$(if $(FEATURES),$(COMMA)$(FEATURES))
PGRX_PG_CONFIG_PATH := $(shell command -v $(PG_CONFIG))
export PGRX_PG_CONFIG_PATH
UNAME := $(shell uname -s)
EXT := $(if $(filter Darwin,$(UNAME)),dylib,so)
PKGLIBDIR := $(shell $(PG_CONFIG) --pkglibdir)
SHAREDIR := $(shell $(PG_CONFIG) --sharedir)

define CHECK_PG_MAJOR
@case "$(PG_MAJOR)" in \
	17|18|19) ;; \
	*) echo "Unsupported or undetected PostgreSQL major version '$(PG_MAJOR)' from PG_CONFIG=$(PG_CONFIG); supported: 17, 18, 19" >&2; exit 1 ;; \
esac
endef

.PHONY: build test integration install
build:
	$(CHECK_PG_MAJOR)
	cargo build -p pg-flaro --release --locked --no-default-features --features "$(CARGO_FEATURES)"
test:
	cargo test --locked
integration:
	$(CHECK_PG_MAJOR)
	cargo build -p pg-flaro --locked --no-default-features --features "$(CARGO_FEATURES)"
	python3 scripts/integration.py
install: build
	install -d "$(DESTDIR)$(PKGLIBDIR)" "$(DESTDIR)$(SHAREDIR)/extension"
	install -m 755 target/release/libpg_flaro.$(EXT) "$(DESTDIR)$(PKGLIBDIR)/pg_flaro.$(EXT)"
	install -m 644 crates/pg-flaro/pg_flaro.control crates/pg-flaro/sql/pg_flaro--0.1.0.sql "$(DESTDIR)$(SHAREDIR)/extension/"

ifneq (,$(findstring journal-prototype,$(FEATURES)))
	install -m 644 crates/pg-flaro/pg_flaro_journal.control "$(DESTDIR)$(SHAREDIR)/extension/"
	install -m 644 crates/pg-flaro/sql/journal-prototype.sql "$(DESTDIR)$(SHAREDIR)/extension/pg_flaro_journal--0.1.0.sql"
endif
