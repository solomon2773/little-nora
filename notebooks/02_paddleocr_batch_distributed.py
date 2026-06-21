# Databricks notebook source
# MAGIC %md
# MAGIC # PaddleOCR batch OCR across multiple Serverless GPUs
# MAGIC
# MAGIC Fan a folder of images out across GPUs with the `serverless_gpu`
# MAGIC `@distributed` API. Each GPU process:
# MAGIC
# MAGIC 1. builds its own `PaddleOCR` instance,
# MAGIC 2. takes its shard of the file list (data loading happens *inside* the
# MAGIC    distributed function, per Databricks guidance — avoids pickling the dataset),
# MAGIC 3. writes one JSON of OCR results per image to the output Volume.
# MAGIC
# MAGIC **Before you run:** attach to **Serverless** compute with the GPU accelerator
# MAGIC that matches `GPU_TYPE` below.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Install `serverless_gpu` on the driver
# MAGIC
# MAGIC Paddle itself is installed *inside* the remote function (cell 3) so the build
# MAGIC matches the remote GPU. The driver only needs `serverless_gpu` to launch.

# COMMAND ----------

# MAGIC %pip install --quiet serverless_gpu

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Configure the job
# MAGIC
# MAGIC - `GPU_TYPE` must equal the accelerator the notebook is attached to (`a10` / `h100`).
# MAGIC - `GPUS` must be 1, 2, 4, 8, or a multiple of 8.
# MAGIC - Use Unity Catalog Volume paths for input/output so results persist.

# COMMAND ----------

GPU_TYPE = "a10"        # "a10" or "h100" — must match the attached accelerator
GPUS = 2                # 1, 2, 4, 8, or a multiple of 8

INPUT_DIR = "/Volumes/main/default/ocr/images"      # folder of images to OCR
OUTPUT_DIR = "/Volumes/main/default/ocr/results"    # one <name>.json written per image
LANG = "en"             # "en", "ch", "japan", "korean", ...

# Paddle pip index per GPU type (see README "match CUDA to the GPU").
PADDLE_INDEX = {"a10": "cu123", "h100": "cu129"}[GPU_TYPE]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Define the distributed OCR function
# MAGIC
# MAGIC Everything referenced here runs on the remote GPU workers, so imports,
# MAGIC the Paddle install, model construction, and file I/O all live inside.

# COMMAND ----------

import os
import subprocess
import sys

from serverless_gpu import distributed
from serverless_gpu import runtime as rt


@distributed(gpus=GPUS, gpu_type=GPU_TYPE, remote=True)
def ocr_folder(input_dir: str, output_dir: str, lang: str, paddle_index: str) -> int:
    """OCR this rank's shard of `input_dir`, writing one JSON per image.

    Returns the number of images this rank processed.
    """
    # --- install Paddle to match THIS GPU's CUDA build -----------------------
    subprocess.check_call([
        sys.executable, "-m", "pip", "install", "--quiet",
        "paddlepaddle-gpu==3.3.0",
        "-i", f"https://www.paddlepaddle.org.cn/packages/stable/{paddle_index}/",
    ])
    subprocess.check_call([
        sys.executable, "-m", "pip", "install", "--quiet", "-U", "paddleocr>=3.2.0",
    ])

    from paddleocr import PaddleOCR

    rank = rt.get_global_rank()
    world = rt.get_world_size()

    # --- shard the file list across ranks ------------------------------------
    exts = {".png", ".jpg", ".jpeg", ".bmp", ".tif", ".tiff", ".webp"}
    all_images = sorted(
        os.path.join(input_dir, f)
        for f in os.listdir(input_dir)
        if os.path.splitext(f)[1].lower() in exts
    )
    my_images = all_images[rank::world]  # round-robin shard
    os.makedirs(output_dir, exist_ok=True)

    if rank == 0:
        print(f"{len(all_images)} images across {world} GPU(s)")

    # --- one model per process -----------------------------------------------
    ocr = PaddleOCR(
        lang=lang,
        device="gpu",
        use_doc_orientation_classify=False,
        use_doc_unwarping=False,
        use_textline_orientation=True,
    )

    processed = 0
    for path in my_images:
        name = os.path.splitext(os.path.basename(path))[0]
        for res in ocr.predict(path):
            res.save_to_json(os.path.join(output_dir, f"{name}.json"))
        processed += 1

    print(f"[rank {rank}] processed {processed} image(s)")
    return processed

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Launch
# MAGIC
# MAGIC `.distributed(...)` blocks until all ranks finish and returns a list with one
# MAGIC return value per GPU.

# COMMAND ----------

counts = ocr_folder.distributed(INPUT_DIR, OUTPUT_DIR, LANG, PADDLE_INDEX)
print("images processed per GPU:", counts, "| total:", sum(counts))

# COMMAND ----------

# MAGIC %md
# MAGIC Results are in `OUTPUT_DIR` as `<image-name>.json`. Load them into a Spark /
# MAGIC Delta table for downstream use, e.g.:
# MAGIC
# MAGIC ```python
# MAGIC df = spark.read.json(f"{OUTPUT_DIR}/*.json")
# MAGIC df.write.mode("overwrite").saveAsTable("main.default.ocr_results")
# MAGIC ```
