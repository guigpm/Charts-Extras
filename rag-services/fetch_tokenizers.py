"""Install pinned upstream tokenizers into the Gateway image or CI cache."""
from hashlib import sha256
from pathlib import Path
import sys
from urllib.request import urlopen


ARTIFACTS = {
    "qwen3": ("Qwen/Qwen3-8B", "a80f5e57cce20e57b65145f4213844dec1a80834",
              "aeb13307a71acd8fe81861d94ad54ab689df773318809eed3cbe794b4492dae4"),
    "qwen2.5-coder": ("Qwen/Qwen2.5-Coder-7B-Instruct", "686220118f733b5fe32992d02604a41f3a45b585",
                     "c0382117ea329cdf097041132f6d735924b697924d6f6fc3945713e96ce87539"),
    "gpt-oss": ("openai/gpt-oss-20b", "ec854da5735f125fe36f080d8013482590f9ad7d",
                "0614fe83cadab421296e664e1f48f4261fa8fef6e03e63bb75c20f38e37d07d3"),
}


def install(directory):
    directory.mkdir(parents=True, exist_ok=True)
    for name, (repo, revision, digest) in ARTIFACTS.items():
        target = directory / f"{name}.json"
        if target.is_file() and sha256(target.read_bytes()).hexdigest() == digest:
            continue
        with urlopen(f"https://huggingface.co/{repo}/resolve/{revision}/tokenizer.json", timeout=60) as response:
            content = response.read(32 * 1024 * 1024 + 1)
        if sha256(content).hexdigest() != digest:
            raise ValueError(f"Unexpected SHA-256 for tokenizer {name}")
        target.write_bytes(content)


if __name__ == "__main__":
    install(Path(sys.argv[1]))
