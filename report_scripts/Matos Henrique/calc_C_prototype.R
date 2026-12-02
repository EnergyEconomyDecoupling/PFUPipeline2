#' Calculate allocation matrices
#'
#' In the CL-PFU database, allocation matrices (**C**_Y and **C**_U_EIOU)
#' at the country level are used to calculate useful energy
#' in the final demand (**Y**) and energy industry own use (**U**_EIOU)
#' matrices for each individual country.
#' The countries are subsequently aggregated to regions.
#' Thus, regions do not have allocation matrices.
#' This function calculates allocation matrices
#' for any aggregated region from its
#' countrys' **Y**_f, **Y**_fu_details,
#' **U**_EIOU_f, **U**_EIOU_fu_details, and
#' **eta**_i matrices.
#' As such, this function can calculate
#' **C**_Y and **C**_EIOU matrices
#' that did not formerly exist
#' for aggregated regions.
#' This function also works for countries where
#' allocation matrices are already known, which
#' provides a good way to test the algorithm
#' encoded in this function.
#'
#' The algorithm is as follows:
#'
#' 1. for each country in the aggregation,
#'    use the useful-stage details matrices
#'    and final-to-useful efficiencies to
#'    calculate the final energy associated with each
#'    useful energy carrier.
#' 2. Aggregate the final energy version of the
#'    details matrices.
#' 3. Calculate allocation fractions by dividing
#'    by the aggregated final energy values.
#'
#' The incoming data frame (`.sutmats`)
#' must be in the correct shape and
#' contain the following columns:
#'
#' - `Y` (final demand)
#' -
#' -
#' -
#'
#'
#' @param .sutmats An optional data frame of mass or energy
#'                 (conserved quantities)
#'                 conversion chains in wide-by-matrix format.
#' @param Y_f The **Y**_f matrix or the name of a column in `.sutmats`
#'            that contains the same.
#'            This matrix is the final demand matrix when
#'            the last stage is final energy.
#'            Rows should contain names of final energy carriers, and
#'            columns should contain sectors.
#'            Default is "`r paste0(Recca::psut_cols$Y, "___", all_stages$final)`".
#' @param Y_fu_details The **Y**_fu_details matrix or the name of a column in `.sutmats`
#'                     that contains the same.
#'                     This is a "details" matrix that has
#'                     final energy carriers and sectors in rows (with arrow notation) and
#'                     fu machines and useful energy carriers in columns (with from notation).
#'                     Default is "`r Recca::psut_cols$Y_fu_details`".
#' @param U_eiou_f The **U**_eiou_f matrix or name of the column in `.sutmats`
#'                 that contains the same.
#'                 This matrix is the energy industry own use matrix
#'                 when the last stage is final energy.
#'                 Rows should contain names of final energy carriers, and
#'                 columns should contain EIOU machines.
#'                 Default is "`r paste0(Recca::psut_cols$U_eiou,  "___", all_stages$final)`".
#' @param U_eiou_fu_details The **U**_eiou_fu_details matrix or the name of a column in `.sutmats`
#'                          that contains the same.
#'                          This is a "details" matrix that has
#'                          final energy carriers and energy industry own use
#'                          machines in rows (with arrow notation) and
#'                          final-to-useful machines and useful energy carriers
#'                          in columns (with from notation).
#'                          Default is "`r Recca::psut_cols$U_eiou_fu_details`".
#' @param eta_i The **eta**_i vector or the name of a column in `.sutmats`
#'              that contains the same.
#'              This vector gives the energy efficiency of all final-to-useful machines.
#'              Rows should contain machine names and useful energy carriers
#'              (with arrow notation).
#'              Default is "`r Recca::efficiency_cols$eta_i`".
#' @param vectorized_notation The notation used internally when a matrix
#'                            is vectorized.
#'                            Default is `RCLabels::arrow_notation`.
#' @param details_col_notation The notation for the column names of the
#'                             details matrices.
#'                             Default is `RCLabels::from_notation`.
#' @param eta_i_rowtype The row type for the `eta_i` vector to be used internally.
#'                      Typically, the `eta_i` vector has a row type of "Product".
#'                      However, `U_eiou_fu_details` typically has
#'                      column type of "Industry -> Product",
#'                      which won't match when post-multiplying
#'                      `U_eiou_fu_details` by `eta_i_hat_inv` internally.
#'                      The default is "Industry -> Product" to enable matching
#'                      column and row types.
#' @param C_Y_colname The name of the output column that contains calculated
#'                    allocation matrices for final demand (**C**_Y).
#'                    Default is "`r Recca::alloc_cols$C_Y`".
#' @param C_eiou_colname The name of the output column that contains calculated
#'                         allocation matrices for energy industry own use
#'                         (**C**_EIOU).
#'                         Default is "`r Recca::alloc_cols$C_eiou`".
#'
#' @returns A data frame with pre-existing metadata and two new columns,
#'          `C_Y_colname` and `C_eiou_colname`.
#'
#' @export
#'
#' @examples
#' Yf <- matrix(c(215, 0,
#'                0, 45),
#'              byrow = TRUE,
#'              nrow = 2, ncol = 2,
#'              dimnames = list(c("Ef1", "Ef2"),
#'                              c("S1", "S2"))) |>
#'   matsbyname::setrowtype("Product") |>
#'   matsbyname::setcoltype("Industry")
#' Yfudetails <- matrix(c(20, 34.5, 0,
#'                        0, 0, 0,
#'                        0, 0, 0,
#'                        0, 0, 22.5),
#'                      byrow = TRUE,
#'                      nrow = 4, ncol = 3,
#'                      dimnames = list(c("Ef1 -> S1", "Ef1 -> S2",
#'                                        "Ef2 -> S1", "Ef2 -> S2"),
#'                                      c("Eu1 [from M1]", "Eu2 [from M2]",
#'                                        "Eu3 [from M3]"))) |>
#'   matsbyname::setrowtype("Product -> Industry") |>
#'   matsbyname::setcoltype("Product [from Industry]")
#' etai_vec <- matrix(c(0.2,
#'                      0.3,
#'                      0.5),
#'                     dimnames = list(c("M1 -> Eu1",
#'                                       "M2 -> Eu2",
#'                                       "M3 -> Eu3"),
#'                                     "col")) |>
#'   matsbyname::setcoltype("Industry")
#' # For simplicity, assume that Y_EIOU_f is the same as Yf.
#' U_EIOU_f <- Yf
#' U_EIOU_fu_details <- Yfudetails
#'
#' calc_C_Y_C_EIOU(Y_f = Yf, Y_fu_details = Yfudetails,
#'                 U_eiou_f = U_EIOU_f, U_eiou_fu_details = U_EIOU_fu_details,
#'                 eta_i = etai_vec)
calc_C_Y_C_EIOU_2 <- function(.sutmats = NULL,
                              Y = Recca::psut_cols$Y,
                              Y_fu_details = Recca::psut_cols$Y_fu_details,
                              U_eiou_fu_details = Recca::psut_cols$U_eiou_fu_details,
                              eta_i = Recca::efficiency_cols$eta_i,
                              vectorized_notation = RCLabels::arrow_notation,
                              details_col_notation = RCLabels::from_notation,
                              eta_i_rowtype = "Industry -> Product",
                              country_colname = Recca::psut_cols$country,
                              # Internal column names
                              Y_f_details = "Y_f_details",
                              U_EIOU_f_details = "U_EIOU_f_details",
                              matnames = "matnames",
                              matvals = "matvals",
                              # Output column names
                              C_Y_colname = Recca::alloc_cols$C_Y,
                              C_eiou_colname = Recca::alloc_cols$C_eiou) {

  .sutmats |>
    dplyr::mutate(
      etai_hat_inv = eta_i |>
        # To get correct row and column types.
        matsbyname::setrowtype(eta_i_rowtype) |>
        matsbyname::hatinv_byname(keep = "rownames"),
      "{Y_f_details}" := .data[[Y_fu_details]] |>
        matsbyname::switch_notation_byname(margin = 2,
                                           from = details_col_notation,
                                           to = vectorized_notation,
                                           flip = TRUE) |>
        matsbyname::matrixproduct_byname(etai_hat_inv) |>
        matsbyname::clean_byname(),

      "{U_EIOU_f_details}" := .data[[U_eiou_fu_details]] |>
        matsbyname::switch_notation_byname(margin = 2,
                                           from = details_col_notation,
                                           to = vectorized_notation,
                                           flip = TRUE) |>
        matsbyname::matrixproduct_byname(etai_hat_inv) |>
        matsbyname::clean_byname(),
      # Remove the eta_i_hat_inv column prior to pivoting
      etai_hat_inv = NULL
    ) |>
    # Pivot to get ready to aggregate
    tidyr::pivot_longer(cols = c(Y_f_details, U_EIOU_f_details),
                        names_to = matnames,
                        values_to = matvals) |>
    # Group before summing across countries
    matsindf::group_by_everything_except(c(country_colname, matvals)) |>
    dplyr::summarise(matvals = matsbyname::sum_byname(matvals, .summarise = TRUE)) |>
    # Pivot wider to separate the details matrices
    tidyr::pivot_wider(names_from = matnames, values_from = matvals) |>
    dplyr::mutate(
      # Calculate fractions of final energy, which are the allocations.
      "{C_Y_colname}" := matsbyname::fractionize_byname(Y_f_details, margin = 1),
      "{C_eiou_colname}" := matsbyname::fractionize_byname(U_EIOU_f_details, margin = 1),
      # Eliminate the unneeded final columns
      "{Y_f_details}" := NULL,
      "{U_EIOU_f_details}" := NULL
    )
}
