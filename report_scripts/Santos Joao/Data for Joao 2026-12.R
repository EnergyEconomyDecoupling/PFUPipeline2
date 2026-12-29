# On 18 December 2026, Joao Santos wrote:
#
# Together with colleagues at IST, I have a paper under revision
# at Energy that relates economic complexity to final-to-useful
# exergy efficiency, using CL-PFU data for 130 countries over
# 1995–2020. One reviewer asks us to separate changes in
# aggregate final-to-useful efficiency due to structural shifts
# in end-uses from those due to changes in conversion efficiency
# within each end-use.

# I already have the final-stage allocations from the
# "Allocated final energy and exergy for Joao" file (v3.0),
# so what I'm missing are the final-to-useful efficiencies.
# Would it be possible to send, for v3.0:

# 1. The final-to-useful exergy efficiencies by machine
#    and useful product (eta_fu, and phi_u if separate),
#    for all countries, at least 1995–2020,
#    in the same format as the allocation and
#    efficiency files you sent Juliette and me for France
#    in June 2025; or, if it is easier on your end,
# 2. Useful exergy by machine/useful product
#    (i.e., the allocated matrices at the useful stage),
#    in the same format as the Allocated file.
#
# Either option would work for me.

conn <- PFUPipelineTools::get_scratchmdb_conn()
on.exit(DBI::dbDisconnect(conn))

# countries <- "PRT"

countries <- unlist(PFUPipelineTools::canonical_countries)

years <- 1995:2020

v_string <- "v3.0"
output_folder <- file.path("~",
                           "OneDrive - University of Leeds",
                           "Fellowship 1960-2015 PFU database research",
                           "Output Data",
                           v_string,
                           "For Joao")
if (!file.exists(output_folder)) {
  dir.create(output_folder)
}


eta_i <- PFUPipelineTools::pl_filter_collect(
  version_string = v_string,
  db_table_name = "Etai",
  Dataset == "CL-PFU IEA+MW",
  Country %in% countries,
  EnergyType == "X",
  Year %in% years,
  create_matsindf = FALSE,
  collect = TRUE,
  conn = conn)



eta_i |>
  write.csv(file = file.path(output_folder,
                             "Etai for Joao.csv"),
            row.names = FALSE)



DBI::dbDisconnect(conn)
