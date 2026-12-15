# Máy RAM thấp: chạy từng chặng, ví dụ `make up STAGE=cp1`, `make verify STAGE=cp1`, `make stop`.
# Không có make (Windows): chạy trực tiếp `bash scripts/up.sh cp1` ...
STAGE ?= cp1

.PHONY: env models up verify test stop status
env:    ; bash scripts/init-env.sh
models: ; bash scripts/models.sh
up:     ; bash scripts/up.sh $(STAGE)
verify: ; bash scripts/verify-$(STAGE).sh
test:   ; @echo "make test: sẽ có ở CP5/CP7"; exit 1
stop:   ; bash scripts/stop.sh
status: ; bash scripts/status.sh
