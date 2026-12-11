
# On 11 Dec 2026, Henrique wrote:

# One of the things I noticed when looking at the allocations
# is that new machines have been added that aren't in the initial data
# I received from you (for example, Glass furnaces).
# If it's not too much trouble, would it be possible
# for you to send me the World aggregate efficiencies data again?
# The file was originally named etai.csv.

# This script downloads and prepares those efficiencies for Henrique.

conn <- PFUPipelineTools::get_scratchmdb_conn()
# conn <- PFUPipelineTools::get_mexerdb_conn(user = "dbcreator")
on.exit(DBI::dbDisconnect(conn))

henrique_dir <- file.path("~",
                          "OneDrive - University of Leeds",
                          "Fellowship 1960-2015 PFU database research",
                          "Output Data",
                          "v3.0",
                          "For Henrique")

etai <- PFUPipelineTools::pl_filter_collect(
  db_table_name = "Etai",
  version_string = "v3.0",
  Dataset == "CL-PFU IEA",
  # Year %in% years,
  Country == "World",
  create_matsindf = FALSE,
  collect = TRUE,
  conn = conn) |>
  dplyr::arrange(Country, i, Year)

etai |>
  write.csv(file = file.path(henrique_dir, "etai.csv"), row.names = FALSE)

DBI::dbDisconnect(conn)
