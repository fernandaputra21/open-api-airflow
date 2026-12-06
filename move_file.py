import glob
import os
import shutil

os.makedirs("data/processed", exist_ok=True)

for path in glob.glob("data/raw/*.json"):
    shutil.move(path, os.path.join("data/processed", os.path.basename(path)))