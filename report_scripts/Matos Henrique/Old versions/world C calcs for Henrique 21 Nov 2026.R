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
# years <- 1971:2020
years <- 1971

country <- "World"

# Download data from the database

print(paste0("Downloading RUVY matrices"))
ruvy <- PFUPipelineTools::pl_filter_collect(
  db_table_name = "PSUTReAllChopAllDsAllGrAll",
  version_string = versn_string,
  Dataset == "CL-PFU IEA",
  EnergyType == "E",
  LastStage %in% c("Final", "Useful"),
  IncludesNEU == TRUE,
  ChoppedMat == "None",
  ChoppedVar == "None",
  ProductAggregation == "Specified",
  IndustryAggregation == "Specified",
  Year %in% years,
  Country == country,
  create_matsindf = TRUE,
  collect = TRUE,
  conn = conn)

print(paste0("Downloading YfuUEIOUfudetails matrices"))
YfuUEIOUfudetails <- PFUPipelineTools::pl_filter_collect(
  db_table_name = "YfuUEIOUfudetails",
  version_string = versn_string,
  Dataset == "CL-PFU IEA",
  EnergyType == "E",
  Year %in% years,
  Country == country,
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
  Country == country,
  IncludesNEU == TRUE,
  LastStage == "Useful",
  create_matsindf = TRUE,
  collect = TRUE,
  conn = conn)

print(paste0("Calculating World C_Y and C_EIOU"))

# Make a single data frame
value_cols <- c("R", "U", "U_feed", "U_EIOU", "r_EIOU", "V", "Y", "S_units")

df <- ruvy |>
  # dplyr::mutate(dplyr::across(dplyr::all_of(value_cols), ~ purrr::map(.x, identity))) |>
  tidyr::pivot_wider(
    names_from = LastStage,
    values_from = dplyr::all_of(value_cols),
    names_glue = "{.value}___{LastStage}"
  ) |>
  dplyr::mutate(
    LastStage = "FU"
  ) |>
  dplyr::left_join(YfuUEIOUfudetails |>
                     dplyr::mutate(LastStage = "FU"),
                   by = c("Dataset", "ValidFromVersion", "ValidToVersion",
                          "Country", "Method", "EnergyType", "LastStage", "Year")) |>
  dplyr::left_join(etai |>
                     dplyr::mutate(LastStage = "FU"),
                   by = c("Dataset", "ValidFromVersion", "ValidToVersion",
                          "Country", "Method", "EnergyType", "LastStage", "IncludesNEU", "Year")) |>
  Recca::calc_C_Y_C_EIOU() |>
  dplyr::arrange(Year) |>
  dplyr::select(-dplyr::matches("(___Final|___Useful)$")) |>
  dplyr::select(-Y_fu_details, -U_EIOU_fu_details, -eta_i) |>
  tidyr::pivot_longer(cols = c("C_Y", "C_EIOU"), names_to = "matnames", values_to = "matvals")

# Check that all rowsums are 1.0
check_rowsums <- df |>
  dplyr::mutate(
    rowsums = matsbyname::rowsums_byname(matvals),
    diffs = matsbyname::difference_byname(rowsums, 1),
    isone = matsbyname::iszero_byname(diffs, tol = 1e-10)
  )
stopifnot(all(unlist(check_rowsums$isone)))




df |>
  matsindf::expand_to_tidy(drop = 0) |>
  dplyr::select(-rowtypes, -coltypes) |>
  dplyr::rename(`Final -> Sector` = "rownames",
                `Machine -> Useful` = "colnames",
                C = "matvals") |>
  # Save results
  write.csv(file = file.path(henrique_dir, "WorldAllocations.csv"), row.names = FALSE)

DBI::dbDisconnect(conn)
