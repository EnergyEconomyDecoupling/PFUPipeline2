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

