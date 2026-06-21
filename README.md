# PaddleOCR on Databricks Serverless GPU

Run [PaddleOCR](https://github.com/PaddlePaddle/PaddleOCR) on
[Databricks Serverless GPU compute](https://docs.databricks.com/aws/en/compute/serverless/gpu).

This repo gives you two ways to run it:

| Notebook | What it does | When to use |
| --- | --- | --- |
| [`notebooks/01_paddleocr_quickstart.py`](notebooks/01_paddleocr_quickstart.py) | Install Paddle, verify the GPU, OCR a single image **interactively** on the notebook's attached GPU | Exploration, demos, small batches |
| [`notebooks/02_paddleocr_batch_distributed.py`](notebooks/02_paddleocr_batch_distributed.py) | Fan a folder of images out across multiple GPUs with the `serverless_gpu` `@distributed` API | Bulk / production OCR jobs |

## The one thing that matters: match Paddle's CUDA build to the GPU

`paddlepaddle-gpu` ships **CUDA-version-specific wheels**. If the wheel's CUDA
build is newer than what the GPU's driver supports, Paddle imports but every op
falls back to (or crashes on) the GPU. Databricks Serverless GPU exposes two
accelerators, each with a fixed CUDA version:

| GPU (`gpu_type`) | System CUDA | Paddle pip index | Install |
| --- | --- | --- | --- |
| `a10` | 12.4 | `cu123` | `pip install paddlepaddle-gpu==3.3.0 -i https://www.paddlepaddle.org.cn/packages/stable/cu123/` |
| `h100` | 12.9 | `cu129` | `pip install paddlepaddle-gpu==3.3.0 -i https://www.paddlepaddle.org.cn/packages/stable/cu129/` |

The notebooks detect the CUDA version automatically and pick the right index —
you don't have to hard-code it — but this is the table to reach for if you ever
install Paddle by hand.

> PaddlePaddle publishes indexes for `cu118`, `cu123`, `cu126`, `cu129`, and
> `cu130`. Pick the **highest index that is ≤ the GPU's CUDA version** so the
> driver can run the kernels. That's why A10 (12.4) uses `cu123`, not `cu126`.

## Quick start (interactive)

1. Open `notebooks/01_paddleocr_quickstart.py` as a notebook in your Databricks
   workspace (import the file, or clone this repo via Repos / Git folders).
2. Attach the notebook to **Serverless** compute and select a GPU accelerator
   (A10 or H100) in the environment side panel. See
   [Serverless GPU compute](https://docs.databricks.com/aws/en/compute/serverless/gpu).
3. Run all cells. The first cells install Paddle for the detected CUDA version,
   restart Python, confirm the GPU is visible, then OCR a sample image.

## Scale-out (batch)

`notebooks/02_paddleocr_batch_distributed.py` uses the
[`serverless_gpu`](https://api-docs.databricks.com/python/serverless_gpu/overview.html)
library. You point it at a folder of images (a UC Volume path works well), set
`GPUS` / `GPU_TYPE`, and it shards the file list across GPUs, runs PaddleOCR on
each shard, and writes one JSON of results per image. Each GPU process builds its
own `PaddleOCR` instance and loads only its shard of the data (data loading lives
*inside* the `@distributed` function, as Databricks recommends, to avoid pickling
the whole dataset).

## Notes & gotchas

- **Storage:** read/write images and results from a
  [Unity Catalog Volume](https://docs.databricks.com/aws/en/volumes/) (e.g.
  `/Volumes/<catalog>/<schema>/<volume>/...`). The local container disk is
  ephemeral.
- **Model downloads:** PaddleOCR downloads its detection/recognition models on
  first use. Set `PADDLE_PDX_MODEL_SOURCE=BOS` (default) or point
  `PADDLEX_HOME` / `PADDLE_PDX_CACHE_HOME` at a Volume to cache them across runs.
- **`gpu_type` must match the attached accelerator.** `@distributed(gpu_type='h100')`
  fails if the notebook is on A10, and vice versa.
- **`gpus`** for remote runs must be `1`, `2`, `4`, `8`, or a multiple of `8`.
- Versions here target **PaddleOCR 3.x** (the `.predict()` API) and
  **paddlepaddle-gpu 3.3.0**. Pin to whatever is current for you.

## References

- [Serverless GPU compute](https://docs.databricks.com/aws/en/compute/serverless/gpu)
- [Serverless GPU API (`serverless_gpu`)](https://api-docs.databricks.com/python/serverless_gpu/overview.html)
- [Multi-GPU workload](https://docs.databricks.com/aws/en/machine-learning/ai-runtime/distributed-training)
- [PaddlePaddle install guide](https://www.paddlepaddle.org.cn/documentation/docs/en/install/pip/linux-pip_en.html)
- [PaddleOCR](https://github.com/PaddlePaddle/PaddleOCR)
