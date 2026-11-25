import kagglehub
import shutil
import os

# Download dataset
path = kagglehub.dataset_download(
    "ishankarnick/santa-2026-frontier-programs/versions/69"
)

# Destination folder
destination = r"C:\Users\hp\Downloads\mini-projet-big-data\Santa-2026"

# Create folder if it doesn't exist
os.makedirs(destination, exist_ok=True)

# Copy downloaded dataset
shutil.copytree(path, destination, dirs_exist_ok=True)

print("Dataset saved successfully at:", destination)