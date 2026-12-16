
import DataEngineering.HW7.src.common as common


def select_batch(catalog):
    silver = catalog.load_table(common.SILVER_VACANCIES).scan(
        selected_fields=("vacancy_id", "published_at", "name"),
    ).to_pandas()
    bronze = catalog.load_table(common.BRONZE_VACANCIES).scan(
        selected_fields=("vacancy_id", "description"),
    ).to_pandas()
    bronze["vacancy_id"] = bronze["vacancy_id"].astype("int64")

    vacancies = silver.merge(bronze, on="vacancy_id", how="inner")
    ordered = vacancies.sort_values(["published_at", "vacancy_id"], ascending=[False, False])
    unique = ordered.drop_duplicates(subset="description", keep="first")
    batch = unique.head(common.BATCH_SIZE)

    return silver, ordered, unique, batch


def main():
    log = common.StageLog("01_batch")
    catalog = common.load_catalog()

    silver, ordered, unique, batch = select_batch(catalog)

    log(f"{common.SILVER_VACANCIES}: {len(silver)} vacancies of the segment")
    log(f"sorted by published_at, then by vacancy_id, both descending: {len(ordered)} rows")
    log(f"after dropping vacancies with an identical description (the first one is kept): {len(unique)} rows")
    log(f"batch: first {len(batch)} vacancies")

    latest = batch["published_at"].max()
    earliest = batch["published_at"].min()
    log(f"published from {earliest:%Y-%m-%d} to {latest:%Y-%m-%d}")
    log(f"unique vacancy_id: {batch['vacancy_id'].nunique()}, unique descriptions: {batch['description'].nunique()}")

    log("== first rows of the batch")
    log.table(
        ["vacancy_id", "published", "name"],
        [(row.vacancy_id, f"{row.published_at:%Y-%m-%d}", row.name) for row in batch.head(5).itertuples()],
    )

    common.RESULTS_DIR.mkdir(exist_ok=True)
    batch[["vacancy_id", "name", "description", "published_at"]].to_csv(common.SOURCE_BATCH_FILE, index=False, encoding="utf-8")
    log(f"batch saved to {common.SOURCE_BATCH_FILE.as_posix()}")


if __name__ == "__main__":
    main()
