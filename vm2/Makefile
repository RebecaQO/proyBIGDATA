.PHONY: help render dirs build core serving stop verify

help:
	@echo "Objetivos disponibles en VM2:"
	@echo "  make render   - Renderiza plantillas config/**/*.tmpl"
	@echo "  make dirs     - Crea directorios bind mount con permisos"
	@echo "  make build    - Construye judicial/hadoop-spark:1.0"
	@echo "  make core     - Espera a VM1 e inicia perfil core"
	@echo "  make serving  - Espera a VM1 e inicia perfil serving"
	@echo "  make stop     - Detiene todos los servicios"
	@echo "  make verify   - Verifica el estado de los servicios de VM2"

render:
	./scripts/render-config.sh

dirs:
	./scripts/init-dirs.sh

build:
	./scripts/build-images.sh

core:
	./scripts/join-cluster.sh core && ./scripts/start.sh core

serving:
	./scripts/join-cluster.sh serving && ./scripts/start.sh serving

stop:
	./scripts/stop.sh

verify:
	./scripts/verify-services.sh
