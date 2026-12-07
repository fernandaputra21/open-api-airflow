from collections import Counter
import glob
import os

# Compare files in processed Delete files in raw already exist
filenames = []
for filename in glob.glob(r"data/raw/*.json")+glob.glob(r"data/processed/*.json"):
    filename = filename.strip(r'data/raw/').strip(r'data/processed/')
    filenames.append(filename)


counts = Counter(filenames)
duplicates = list(filter(lambda x: counts[x] > 1, counts))

try:
    for duplicate in duplicates:
        os.remove(f'data/raw/{duplicate}') 
        # print(duplicates)
except FileNotFoundError as e:
    print(str(e))