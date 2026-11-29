.PHONY: help render dirs build core serving tools stop verify pipeline queries evidence

help:
	@echo "Objetivos disponibles en VM1:"
	@echo "  make render    - Renderiza plantillas config/**/*.tmpl"
	@echo "  make dirs      - Crea directorios bind mount con permisos"
	@echo "  make build     - Construye imágenes locales (hadoop-spark, superset)"
	@echo "  make core      - Inicia perfil core"
	@echo "  make serving   - Inicia perfil serving"
	@echo "  make tools     - Inicia spark-client"
	@echo "  make stop      - Detiene todos los servicios"
	@echo "  make verify    - Verifica el estado de los servicios de VM1"
	@echo "  make pipeline  - Ejecuta el pipeline E2E"
	@echo "  make queries   - Ejecuta las 10 consultas Trino"
	@echo "  make evidence  - Recolecta evidencias en ../evidencias"

render:
	./scripts/render-config.sh

dirs:
	./scripts/init-dirs.sh

build:
	./scripts/build-images.sh

core:
	./scripts/start.sh core

serving:
	./scripts/start.sh serving

tools:
	docker compose --profile tools up -d spark-client

stop:
	./scripts/stop.sh

verify:
	./scripts/verify-services.sh

pipeline:
	./scripts/run_pipeline.sh

queries:
	./scripts/run-queries.sh

evidence:
	./scripts/collect-evidence.sh
