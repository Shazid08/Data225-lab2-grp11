# 🍃 DATA 225 Lab 2: The Movies Dataset in MongoDB

Group 11 lab for **DATA 225: Database Systems for Analytics** at San José State University (SJSU).

Lab 2 picks up from [Lab 1](https://github.com/Shazid08/Data225-lab1-grp11), which used relational MySQL. Here the same movie data is **denormalized** into documents and loaded into **MongoDB Atlas**, then queried as a NoSQL store.

## 📂 Contents

| File | Description |
|---|---|
| `denormalize.py` | Merges movies metadata, credits, keywords and links into one denormalized dataset (type fixes, null and zero-value handling, de-duplication) |
| `Transfer.ipynb` | Connects to MongoDB Atlas and uploads the denormalized CSV as documents |
| `iteration.ipynb` | MongoDB queries and iterations run on the uploaded collection |
| `Queries.pdf` | The lab's queries and their outputs |

## 📊 Data

The source data is the Kaggle [The Movies Dataset](https://www.kaggle.com/datasets/rounakbanik/the-movies-dataset). The files are too large for GitHub, so they are kept on **[Google Drive](https://drive.google.com/drive/folders/16OzB0VdiylHO1yxn9MYr09MuGIV_5Iqy)**.

## 🛠️ Tech stack

Python · pandas · PyMongo · MongoDB Atlas · Jupyter

## 🚀 Running it

```bash
pip install pandas pymongo
# 1. Download the CSVs from the Drive folder into this directory
python denormalize.py
# 2. Put your own MongoDB connection string into Transfer.ipynb, then run it
# 3. Run iteration.ipynb to query the collection
```
