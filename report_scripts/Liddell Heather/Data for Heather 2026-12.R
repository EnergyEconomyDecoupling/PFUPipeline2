# On 14 December 2026, Heather Liddell wrote:
#
# Thanks again for the great meeting earlier today!
# I'd love to take you up on your offer to share data from CL-PFU v3
# as well as underlying licensed datasets from IEA where feasible.
# These are the datasets that would be most useful to me
# if they exist and are shareable:
#
# * Aggregate and sector specific useful exergy (and useful energy if possible)
#   through the latest year available
# * Useful exergy by end use or useful product, especially industry heat split
#   by temperature
# * IEA extended world energy balances for industry subsectors:
#   iron and steel, cement/non-metallic minerals, chemicals; and final energy use
#   by sector and fuel, ideally through 2024 or the most recent year you have
#
# For the above I am looking at the following 40 countries
# (of course, happy to filter on my own if more are included):
# Argentina, Australia, Austria, Belgium, Brazil, Canada, China, Denmark, Egypt,
# Finland, France, Germany, Greece, India, Indonesia, Iran, Ireland, Italy,
# Japan, Malaysia, Mexico, Netherlands, Nigeria, Norway, Pakistan, Portugal,
# Saudi Arabia, South Africa, South Korea, Spain, Sweden, Switzerland, Taiwan,
# Thailand, Turkey, United Arab Emirates, United Kingdom, United States,
# Venezuela, Vietnam

conn <- PFUPipelineTools::get_scratchmdb_conn()
on.exit(DBI::dbDisconnect(conn))

# countries <- unlist(PFUPipelineTools::canonical_countries)

countries <- "ARG"
years <- 1971

v_string <- "v3.0"
output_folder <- file.path("~",
                           "OneDrive - University of Leeds",
                           "Fellowship 1960-2015 PFU database research",
                           "Output Data",
                           v_string,
                           "For Heather")
if (!file.exists(output_folder)) {
  dir.create(output_folder)
}


# These items:
#
# * Aggregate and sector specific useful exergy (and useful energy if possible)
#   through the latest year available
# * Useful exergy by end use or useful product, especially industry heat split
#   by temperature
#
# Can be addressed by pulling the Y matrices from the database.

Ymat <- PFUPipelineTools::pl_filter_collect(
  version_string = v_string,
  db_table_name = "PSUTReAllChopAllDsAllGrAll",
  Dataset == "CL-PFU IEA+MW",
  Country %in% countries,
  Year %in% years,
  LastStage == "Useful",
  matname == "Y",
  create_matsindf = FALSE,
  collect = TRUE,
  conn = conn)



Ymat |>
  write.csv(file = file.path(output_folder,
                             "Ymat for Heather.csv"),
            row.names = FALSE)



DBI::dbDisconnect(conn)
