"""One-object HATS import check for the CANDELS release schema."""

from mmu.hats_import import write_hats_from_parquet_dir


def main() -> None:
    root = "/mnt/ceph/users/polymathic/MultimodalUniverse_v2_hats_scratch"
    print(write_hats_from_parquet_dir(
        root + "/candels_acs_smoke_v2",
        output_path=root + "/candels_acs_smoke_v2_hats",
        catalog_name="candels_acs_smoke", n_workers=1, pixel_threshold=8192,
        tmp_dir=root + "/candels_acs_smoke_v2_tmp",
        create_optional_summaries=False), flush=True)


if __name__ == "__main__":
    main()
