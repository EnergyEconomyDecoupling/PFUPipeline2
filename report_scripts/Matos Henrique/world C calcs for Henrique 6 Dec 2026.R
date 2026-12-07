# This script calculates
# C_Y and C_EIOU matrices
# for the World aggregation
# for Henrique Matos (IST, Portugal).

conn <- PFUPipelineTools::get_scratchmdb_conn()
# conn <- PFUPipelineTools::get_mexerdb_conn(user = "dbcreator")
on.exit(DBI::dbDisconnect(conn))

henrique_dir <- file.path("~",
                          "OneDrive - University of Leeds",
                          "Fellowship 1960-2015 PFU database research",
                          "Output Data",
                          "v3.0",
                          "For Henrique")

versn_string <- "v3.0"
years <- 1971:2020
# years <- 1971

countries <- unlist(PFUPipelineTools::canonical_countries)

# Download data from the database

print(paste0("Downloading YfuUEIOUfudetails matrices"))
YfuUEIOUfudetails <- PFUPipelineTools::pl_filter_collect(
  db_table_name = "YfuUEIOUfudetails",
  version_string = versn_string,
  Dataset == "CL-PFU IEA",
  EnergyType == "E",
  Year %in% years,
  Country %in% countries,
  create_matsindf = TRUE,
  collect = TRUE,
  conn = conn)

print(paste0("Downloading etai matrices"))
etai <- PFUPipelineTools::pl_filter_collect(
  db_table_name = "Etai",
  version_string = versn_string,
  Dataset == "CL-PFU IEA",
  EnergyType == "E",
  Year %in% years,
  Country %in% countries,
  IncludesNEU == TRUE,
  LastStage == "Useful",
  create_matsindf = TRUE,
  collect = TRUE,
  conn = conn)

print("Calculating World C_Y and C_EIOU")

C_Y_C_EIOU_World <- YfuUEIOUfudetails |>
  dplyr::left_join(etai, by = c("Dataset", "ValidFromVersion", "ValidToVersion",
                                "Country", "Method", "EnergyType", "LastStage", "Year")) |>
  dplyr::arrange(Country, Year) |>
  Recca::calc_C_Y_C_EIOU() |>
  dplyr::mutate(
    Country = "World"
  ) |>
  dplyr::relocate(Country, .after = ValidToVersion)

C_Y_C_EIOU_World |>
  tidyr::pivot_longer(cols = c("C_Y", "C_EIOU"),
                      names_to = "matnames",
                      values_to = "matvals") |>
  matsindf::expand_to_tidy(drop = 0) |>
  dplyr::select(-rowtypes, -coltypes) |>
  dplyr::rename(`Final -> Sector` = "rownames",
                `Machine -> Useful` = "colnames",
                C = "matvals") |>
  # Save results
  write.csv(file = file.path(henrique_dir, "WorldAllocations.csv"), row.names = FALSE)

DBI::dbDisconnect(conn)
