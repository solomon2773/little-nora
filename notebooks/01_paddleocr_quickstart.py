# Databricks notebook source
# MAGIC %md
# MAGIC # PaddleOCR on Databricks Serverless GPU — Quickstart
# MAGIC
# MAGIC Run PaddleOCR interactively on the GPU attached to this serverless notebook.
# MAGIC
# MAGIC **Before you run:** attach this notebook to **Serverless** compute and pick a
# MAGIC GPU accelerator (A10 or H100) in the environment panel.
# MAGIC
# MAGIC Order of cells: detect CUDA → install matching Paddle build → restart Python →
# MAGIC verify GPU → OCR an image.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Detect the GPU's CUDA version and choose the Paddle index
# MAGIC
# MAGIC `paddlepaddle-gpu` wheels are CUDA-specific. We pick the highest published
# MAGIC index that is `<=` the GPU's CUDA version so the driver can run the kernels.

# COMMAND ----------

import torch

# torch ships pre-installed on serverless GPU and reports the system CUDA build.
cuda = torch.version.cuda or "12.6"
major, minor = (int(x) for x in cuda.split(".")[:2])
cuda_int = major * 10 + minor

# Published Paddle indexes (CUDA build -> index dir), highest first.
PADDLE_INDEXES = [(129, "cu129"), (126, "cu126"), (123, "cu123"), (118, "cu118")]
paddle_index = next((idx for ver, idx in PADDLE_INDEXES if ver <= cuda_int), "cu126")

print(f"Detected CUDA {cuda}  ->  paddle index '{paddle_index}'")
print(f"GPU available to torch: {torch.cuda.is_available()} "
      f"({torch.cuda.get_device_name(0) if torch.cuda.is_available() else 'n/a'})")

# Export for the %pip cell below to read.
import os
os.environ["PADDLE_INDEX"] = paddle_index

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Install PaddlePaddle-GPU + PaddleOCR
# MAGIC
# MAGIC We install with `%pip` so the libraries are notebook-scoped. The index is read
# MAGIC from the `PADDLE_INDEX` env var set above.
# MAGIC
# MAGIC If `%pip` cannot expand the env var in your workspace, replace
# MAGIC `$PADDLE_INDEX` with the literal index printed above (`cu123` for A10,
# MAGIC `cu129` for H100).

# COMMAND ----------

# MAGIC %pip install --quiet "paddlepaddle-gpu==3.3.0" -i "https://www.paddlepaddle.org.cn/packages/stable/$PADDLE_INDEX/"
# MAGIC %pip install --quiet -U "paddleocr>=3.2.0"

# COMMAND ----------

# Notebook-scoped installs require a Python restart before importing.
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Verify Paddle sees the GPU
# MAGIC
# MAGIC `run_check()` runs a tiny op on the GPU; `get_device()` should report `gpu`.

# COMMAND ----------

import paddle

print("paddle version :", paddle.__version__)
print("compiled w/cuda:", paddle.device.is_compiled_with_cuda())
print("gpu count      :", paddle.device.cuda.device_count())
print("device         :", paddle.device.get_device())
paddle.utils.run_check()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. OCR an image
# MAGIC
# MAGIC Point `IMAGE_PATH` at any image. The default downloads a PaddleOCR sample so
# MAGIC the notebook is runnable as-is. For real work, read images from a Unity
# MAGIC Catalog Volume, e.g. `/Volumes/<catalog>/<schema>/<volume>/img.png`.

# COMMAND ----------

import os
import urllib.request

IMAGE_PATH = "/tmp/paddleocr_sample.png"
if not os.path.exists(IMAGE_PATH):
    urllib.request.urlretrieve(
        "https://paddleocr.bj.bcebos.com/PP-OCRv3/ch/test_2.jpg", IMAGE_PATH
    )

# COMMAND ----------

from paddleocr import PaddleOCR

# device='gpu' pins inference to the GPU. lang='en' -> switch to 'ch', 'japan', etc.
ocr = PaddleOCR(
    lang="en",
    device="gpu",
    use_doc_orientation_classify=False,
    use_doc_unwarping=False,
    use_textline_orientation=True,
)

results = ocr.predict(IMAGE_PATH)

# COMMAND ----------

# Each element of `results` corresponds to one input image.
for res in results:
    res.print()                       # pretty-print detected text + scores
    res.save_to_json("/tmp/ocr_out")  # structured results
    res.save_to_img("/tmp/ocr_out")   # annotated image

# COMMAND ----------

# Pull the plain text + confidence into a tidy list.
rec_texts = results[0]["rec_texts"]
rec_scores = results[0]["rec_scores"]
for text, score in zip(rec_texts, rec_scores):
    print(f"{score:0.3f}  {text}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next steps
# MAGIC
# MAGIC - Persist results to a Volume / Delta table instead of `/tmp`.
# MAGIC - For many images, use `notebooks/02_paddleocr_batch_distributed.py` to fan
# MAGIC   the work out across multiple GPUs.
