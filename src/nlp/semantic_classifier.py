import torch
from sentence_transformers import SentenceTransformer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import FunctionTransformer

from src.nlp.labels import RANDOM_SEED

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
MODEL_REVISION = "0b6dc4ef7c29dba0d2e99a5db0c855c3102310d8"

CPU_THREADS = 4
BATCH_SIZE = 32


def load_encoder() -> SentenceTransformer:
    torch.set_num_threads(CPU_THREADS)

    return SentenceTransformer(
        MODEL_NAME,
        revision=MODEL_REVISION,
        device="cpu",
        trust_remote_code=False,
        local_files_only=True,
        model_kwargs={"use_safetensors": True},
    )


def create_semantic_classifier(
    encoder: SentenceTransformer,
) -> Pipeline:
    return Pipeline(
        [
            (
                "embeddings",
                FunctionTransformer(
                    func=encoder.encode,
                    validate=False,
                    kw_args={
                        "batch_size": BATCH_SIZE,
                        "normalize_embeddings": True,
                        "convert_to_numpy": True,
                        "show_progress_bar": False,
                    },
                ),
            ),
            (
                "classifier",
                LogisticRegression(
                    solver="lbfgs",
                    max_iter=1000,
                    random_state=RANDOM_SEED,
                ),
            ),
        ]
    )
