#!/usr/bin/env bash
# Tải mô hình embedding 384 chiều vào ./models (một lần). Chỉ lấy file cần cho TEI (bỏ onnx/openvino).
set -euo pipefail
cd "$(dirname "$0")/.."
REPO=sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2
REV=${MODEL_REV:-main}
DEST=models/paraphrase-multilingual-MiniLM-L12-v2
FILES="config.json tokenizer.json tokenizer_config.json special_tokens_map.json sentence_bert_config.json modules.json 1_Pooling/config.json model.safetensors"

mkdir -p "$DEST/1_Pooling"
for f in $FILES; do
  if [ -s "$DEST/$f" ]; then echo "có sẵn  $f"; continue; fi
  echo "tải     $f"
  curl -fL --retry 3 -o "$DEST/$f.part" "https://huggingface.co/$REPO/resolve/$REV/$f"
  mv "$DEST/$f.part" "$DEST/$f"
done
python -c "import json;c=json.load(open('$DEST/config.json'));print('hidden_size =',c['hidden_size'])"
