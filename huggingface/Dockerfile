FROM apache/spark:4.3.0-python3

USER root

# Hugging Face libraries; CPU-only PyTorch keeps the image ~4 GB instead of ~10 GB
# torch first, from the PyTorch index (--index-url, not --extra-index-url: otherwise pip picks the default build)
#   cpu   (default)  docker build -t tap:sparkhf .
#   cu128 (NVIDIA)   docker build --build-arg TORCH_INDEX=cu128 -t tap:sparkhf-gpu .   then: docker run --gpus all ...
ARG TORCH_INDEX=cpu
RUN pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/${TORCH_INDEX} && \
    pip install --no-cache-dir \
    "pandas<3" \
    pyarrow \
    "optimum-onnx[onnxruntime]"    # brings a compatible transformers version

# Cache directory for Hugging Face models (mount a volume here)
RUN mkdir -p /opt/spark/.cache/huggingface && \
    chown -R spark:spark /opt/spark/.cache
ENV HF_HOME=/opt/spark/.cache/huggingface

USER spark
