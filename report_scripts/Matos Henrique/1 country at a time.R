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
years <- 1971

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





  # Sum details matrices
  YfuEEIOUfudetails_sum <- YfuUEIOUfudetails |>
    tidyr::pivot_longer(cols = dplyr::all_of(c("Y_fu_details", "U_EIOU_fu_details")),
                        names_to = "matnames",
                        values_to = "matvals") |>
    matsindf::group_by_everything_except(c("Country", "matvals")) |>
    dplyr::summarise(
      matvals = matsbyname::sum_byname(matvals, .summarise = TRUE),
      .groups = "drop"
    ) |>
    tidyr::pivot_wider(names_from = "matnames", values_from = "matvals") |>
    dplyr::mutate(
      LastStage = "FU"
    )

  df <- ruvy |>
    # Calculate sums
    tidyr::pivot_longer(cols = dplyr::all_of(value_cols),
                        names_to = "matnames",
                        values_to = "matvals") |>
    matsindf::group_by_everything_except(c("Country", "matvals")) |>
    dplyr::summarise(
      matvals = matsbyname::sum_byname(matvals, .summarise = TRUE),
      .groups = "drop"
    ) |>
    tidyr::pivot_wider(names_from = "matnames", values_from = "matvals") |>
    # Calculate efficiencies
    dplyr::mutate(
      eta_i_avg = matsbyname::quotient_byname(
        matsbyname::rowsums_byname(V),
        matsbyname::colsums_byname(U) |>
          matsbyname::transpose_byname()
      ),
    ) |>
    tidyr::pivot_wider(
      names_from = LastStage,
      values_from = dplyr::all_of(c(value_cols, "eta_i_avg")),
      names_glue = "{.value}___{LastStage}"
    ) |>
    dplyr::mutate(
      eta_i_avg___Final = NULL,
      LastStage = "FU"
    ) |>
    dplyr::rename(eta_i = "eta_i_avg___Useful") |>
    dplyr::left_join(YfuEEIOUfudetails_sum,
                     by = c("Dataset", "ValidFromVersion", "ValidToVersion", "Method", "EnergyType", "Year", "LastStage")) |>
    # Now calculate allocation matrices
    Recca::calc_C_Y_C_EIOU() |>
    dplyr::mutate(
      # Check that allocation matrices have rowsums = 1
      rowsums_C_Y = matsbyname::rowsums_byname(C_Y),
      rowsums_C_EIOU = matsbyname::rowsums_byname(C_EIOU),
      rowsums_C_Y_OK = matsbyname::difference_byname(rowsums_C_Y, 1) |>
        matsbyname::iszero_byname() |>
        matsbyname::all_byname(),
      rowsums_C_EIOU_OK = matsbyname::difference_byname(rowsums_C_EIOU, 1) |>
        matsbyname::iszero_byname() |>
        matsbyname::all_byname(),
    )

  stopifnot(all(unlist(df$rowsums_C_Y_OK)))
  stopifnot(all(unlist(df$rowsums_C_EIOU_OK)))




}




print(paste0("Calculating World C_Y and C_EIOU"))


df <- ruvy |>
  dplyr::mutate(dplyr::across(dplyr::all_of(value_cols), ~ purrr::map(.x, identity))) |>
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
