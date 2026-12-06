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

# n_countries <- 2 # To get AGO and ALB.
n_countries <- 38

for (n_countries in 39:length(countries)) {
  these_countries <- countries[1:n_countries]
  print(paste("Working on:", paste0(these_countries, collapse = ", ")))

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
  eta_i_rowtype <- "Industry -> Product"
  vectorized_notation <- RCLabels::arrow_notation
  details_col_notation <- RCLabels::from_notation

  # Check each country individually, manually in this data frame
  df_manual_individ <- ruvy |>
    tidyr::pivot_wider(
      names_from = LastStage,
      values_from = dplyr::all_of(value_cols),
      names_glue = "{.value}___{LastStage}"
    ) |>
    dplyr::mutate(
      LastStage = "Useful"
    ) |>
    dplyr::left_join(YfuUEIOUfudetails,
                     by = c("Dataset", "ValidFromVersion", "ValidToVersion",
                            "Country", "Method", "EnergyType", "LastStage", "Year")) |>
    dplyr::left_join(etai,
                     by = c("Dataset", "ValidFromVersion", "ValidToVersion",
                            "Country", "Method", "EnergyType", "LastStage", "IncludesNEU", "Year")) |>
    dplyr::mutate(
      etai_hat_inv = eta_i |>
        # To get correct row and column types.
        matsbyname::setrowtype(eta_i_rowtype) |>
        matsbyname::hatinv_byname(keep = "rownames"),
      Y_f_details = Y_fu_details |>
        matsbyname::switch_notation_byname(margin = 2,
                                           from = list(details_col_notation),
                                           to = list(vectorized_notation),
                                           flip = TRUE) |>
        # multiply useful stage by inverted efficiencies to obtain final stage energy
        matsbyname::matrixproduct_byname(etai_hat_inv) |>
        matsbyname::clean_byname(),

      U_EIOU_f_details = U_EIOU_fu_details |>
        matsbyname::switch_notation_byname(margin = 2,
                                           from = list(details_col_notation),
                                           to = list(vectorized_notation),
                                           flip = TRUE) |>
        # multiply useful stage by inverted efficiencies to obtain final stage energy
        matsbyname::matrixproduct_byname(etai_hat_inv) |>
        matsbyname::clean_byname(),
      # Divide appropriately by Y___final and U_EIOU___Final
      Y_f_vec_hat_inv = Y___Final |>
        matsbyname::vectorize_byname(notation = list(vectorized_notation)) |>
        matsbyname::hatinv_byname(keep = "rownames"),
      U_EIOU_f_vec_hat_inv = U_EIOU___Final |>
        matsbyname::vectorize_byname(notation = list(vectorized_notation)) |>
        matsbyname::hatinv_byname(keep = "rownames"),
      # Now calculate the allocation matrices
      C_Y = matsbyname::matrixproduct_byname(Y_f_vec_hat_inv, Y_f_details),
      C_EIOU = matsbyname::matrixproduct_byname(U_EIOU_f_vec_hat_inv, U_EIOU_f_details)
    ) |>
    dplyr::arrange(Country, Year)

  # Check each country using the Recca function.
  # aggregate = FALSE eliminates the aggregation step.
  df_recca_individ <- YfuUEIOUfudetails |>
    dplyr::left_join(etai, by = c("Dataset", "ValidFromVersion", "ValidToVersion",
                                  "Country", "Method", "EnergyType", "LastStage", "Year")) |>
    Recca::calc_C_Y_C_EIOU(aggregate = FALSE) |>
    dplyr::arrange(Country, Year)
  # Check that allocation matrices are equal
  assertthat::assert_that(nrow(df_manual_individ) == nrow(df_recca_individ))
  for (i_row in 1:nrow(df_recca_individ)) {

    assertthat::assert_that(matsbyname::equal_byname(df_recca_individ$C_Y[[i_row]],
                                                     df_manual_individ$C_Y[[i_row]],
                                                     tol = 1e-10))
    assertthat::assert_that(matsbyname::equal_byname(df_recca_individ$C_EIOU[[i_row]],
                                                     df_manual_individ$C_EIOU[[i_row]],
                                                     tol = 1e-10))
  }

  # Now try with aggregation
  df_manual_agg <- df_manual_individ |>
    dplyr::mutate(
      C_Y = NULL,
      C_EIOU = NULL,
      R___Final = NULL, R___Useful = NULL, U___Final = NULL, U___Useful = NULL,
      U_feed___Final = NULL, U_feed___Useful = NULL, U_EIOU___Useful = NULL,
      r_EIOU___Final = NULL, r_EIOU___Useful = NULL,
      V___Final = NULL, V___Useful = NULL, Y___Useful = NULL,
      S_units___Final = NULL, S_units___Useful = NULL,
      Y_fu_details = NULL, U_EIOU_fu_details = NULL,
      Y_f_vec_hat_inv = NULL, U_EIOU_f_vec_hat_inv = NULL,
      eta_i = NULL, etai_hat_inv = NULL
    ) |>
    tidyr::pivot_longer(cols = c("Y___Final", "U_EIOU___Final",
                                 "Y_f_details", "U_EIOU_f_details"),
                        names_to = "matnames",
                        values_to = "matvals") |>
    matsindf::group_by_everything_except("Country", "matvals") |>
    dplyr::summarise(matvals = matsbyname::sum_byname(matvals, .summarise = TRUE),
                     .groups = "drop") |>
    tidyr::pivot_wider(names_from = matnames, values_from = matvals) |>
    dplyr::mutate(
      # Divide appropriately by Y___final and U_EIOU___Final
      Y_f_vec_hat_inv = Y___Final |>
        matsbyname::vectorize_byname(notation = list(vectorized_notation)) |>
        matsbyname::hatinv_byname(keep = "rownames"),
      U_EIOU_f_vec_hat_inv = U_EIOU___Final |>
        matsbyname::vectorize_byname(notation = list(vectorized_notation)) |>
        matsbyname::hatinv_byname(keep = "rownames"),
      # Now calculate the allocation matrices
      C_Y = matsbyname::matrixproduct_byname(Y_f_vec_hat_inv, Y_f_details),
      C_EIOU = matsbyname::matrixproduct_byname(U_EIOU_f_vec_hat_inv, U_EIOU_f_details)
    ) |>
    dplyr::arrange(Year)

  df_recca_agg <- YfuUEIOUfudetails |>
    dplyr::left_join(etai, by = c("Dataset", "ValidFromVersion", "ValidToVersion",
                                  "Country", "Method", "EnergyType", "LastStage", "Year")) |>
    Recca::calc_C_Y_C_EIOU() |>
    dplyr::arrange(Year)

  # Check that aggregate allocation matrices are equal
  assertthat::assert_that(nrow(df_manual_agg) == nrow(df_recca_agg))
  for (i_row in 1:nrow(df_recca_agg)) {
    assertthat::assert_that(matsbyname::equal_byname(df_recca_agg$C_Y[[i_row]],
                                                     df_manual_agg$C_Y[[i_row]],
                                                     tol = 1e-10))
    assertthat::assert_that(matsbyname::equal_byname(df_recca_agg$C_EIOU[[i_row]],
                                                     df_manual_agg$C_EIOU[[i_row]],
                                                     tol = 1e-10))
  }
  print("Success!")
  print("")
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
