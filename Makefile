# Day 28 capstone. Máy RAM ~8 GB: `make up` (STAGE=lite, mặc định). Máy >= 16 GB: `make up STAGE=full`.
# Từng chặng: `make up STAGE=cp3`, `make verify STAGE=cp3`. Không có make (Windows): `bash scripts/up.sh lite` ...
STAGE ?= lite

.PHONY: env models up verify test stop status down
env:    ; bash scripts/init-env.sh
models: ; bash scripts/models.sh
up:     ; bash scripts/up.sh $(STAGE)
verify: ; bash scripts/verify-$(STAGE).sh
test:   ; python tests/run_acceptance.py
stop:   ; bash scripts/stop.sh
status: ; bash scripts/status.sh
down:   ; docker compose --profile '*' down -v   # XÓA volume: dựng lại từ máy trống
