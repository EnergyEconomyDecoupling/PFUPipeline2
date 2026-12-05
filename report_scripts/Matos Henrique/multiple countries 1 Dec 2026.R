# This script calculates
# C_Y and C_EIOU matrices
# for the World aggregation
# for Henrique Matos (IST, Portugal).

conn <- PFUPipelineTools::get_scratchmdb_conn()
# conn <- PFUPipelineTools::get_mexerdb_conn(user = "dbcreator")
on.exit(DBI::dbDisconnect(conn))

countries <- unlist(PFUPipelineTools::canonical_countries)

versn_string <- "v3.0"
# years <- 1971:2020
years <- 1971:1972

n_countries <- 2 # To get AGO and ALB.

for (n_countries in 1:length(countries)) {
  these_countries <- countries[1:n_countries]

  # Download data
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
    Country %in% these_countries,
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
    Country %in% these_countries,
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
    Country %in% these_countries,
    IncludesNEU == TRUE,
    LastStage == "Useful",
    create_matsindf = TRUE,
    collect = TRUE,
    conn = conn)



  value_cols <- c("R", "U", "U_feed", "U_EIOU", "r_EIOU", "V", "Y", "S_units")

  # # Make a single data frame
  # df <- ruvy |>
  #   tidyr::pivot_wider(
  #     names_from = LastStage,
  #     values_from = dplyr::all_of(value_cols),
  #     names_glue = "{.value}___{LastStage}"
  #   ) |>
  #   dplyr::mutate(
  #     LastStage = "FU"
  #   ) |>
  #   dplyr::left_join(YfuUEIOUfudetails |>
  #                      dplyr::mutate(LastStage = "FU"),
  #                    by = c("Dataset", "ValidFromVersion", "ValidToVersion",
  #                           "Country", "Method", "EnergyType", "LastStage", "Year")) |>
  #   dplyr::left_join(etai |>
  #                      dplyr::mutate(LastStage = "FU"),
  #                    by = c("Dataset", "ValidFromVersion", "ValidToVersion",
  #                           "Country", "Method", "EnergyType", "LastStage", "IncludesNEU", "Year")) |>
  #   calc_C_Y_C_EIOU_2()



  # Make a single data frame
  # df <- ruvy |>
  #   dplyr::filter(LastStage == Recca::all_stages$useful) |>
  #   dplyr::left_join(YfuUEIOUfudetails,
  #                    by = c("Dataset", "ValidFromVersion", "ValidToVersion",
  #                           "Country", "Method", "EnergyType", "LastStage", "Year")) |>
  #   dplyr::left_join(etai,
  #                    by = c("Dataset", "ValidFromVersion", "ValidToVersion",
  #                           "Country", "Method", "EnergyType", "LastStage", "IncludesNEU", "Year")) |>
  #   calc_C_Y_C_EIOU_2()

  df <- YfuUEIOUfudetails |>
    dplyr::left_join(etai,
                     by = c("Dataset", "ValidFromVersion", "ValidToVersion",
                            "Country", "Method", "EnergyType", "LastStage", "Year")) |>
    Recca::calc_C_Y_C_EIOU()



}

DBI::dbDisconnect(conn)
