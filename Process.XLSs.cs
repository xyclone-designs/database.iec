using Database.IEC.Inputs;

using System;
using System.Collections.Generic;
using System.Linq;

using XycloneDesigns.Apis.General.Tables;
using XycloneDesigns.Apis.IEC.Tables;

namespace Database.IEC
{
    internal partial class Process
    {
        public static class XLSs
        {
            public static void XLS<TXLSSeats, TXLSSeatsRow>(ParametersXLS<TXLSSeats> parameters)
                where TXLSSeatsRow : XLS.Row
                where TXLSSeats : XLS.Seats<TXLSSeatsRow>
            {
                if (parameters.SqliteConnection is null || parameters.ElectoralEvent is null)
                    return;

                Ballot ballotmunicipalitypr = parameters.SqliteConnection.Table<Ballot>()
                    .First(ballot =>
                        ballot.Type != null &&
                        ballot.Type.Contains("pr") &&
                        ballot.PkElectoralEvent == parameters.ElectoralEvent.Pk &&
                        ballot.PkProvince == null &&
                        ballot.PkMunicipality == null &&
                        ballot.PkVotingDistrict == null &&
                        ballot.PkWard == null);
                Ballot ballotmunicipalityward = parameters.SqliteConnection.Table<Ballot>()
                    .First(ballot =>
                        ballot.Type != null &&
                        ballot.Type.Contains("ward") &&
                        ballot.PkElectoralEvent == parameters.ElectoralEvent.Pk &&
                        ballot.PkProvince == null &&
                        ballot.PkMunicipality == null &&
                        ballot.PkVotingDistrict == null &&
                        ballot.PkWard == null);
                List<Ballot> ballotsmunicipality = [..parameters.SqliteConnection.Table<Ballot>()
                    .Where(ballot =>
                        ballot.Type != null &&
                        (ballot.Type.Contains("pr") || ballot.Type.Contains("ward")) &&
                        ballot.PkElectoralEvent == parameters.ElectoralEvent.Pk &&
                        ballot.PkProvince != null &&
                        ballot.PkMunicipality != null &&
                        ballot.PkVotingDistrict == null &&
                        ballot.PkWard == null)];

                ballotmunicipalitypr.List_PkParty_Seats = null;
                ballotmunicipalityward.List_PkParty_Seats = null;
                foreach (Ballot ballotmunicipality in ballotsmunicipality)
                    ballotmunicipality.List_PkParty_Seats = null;

                if (parameters.SqliteConnectionMunicipalities is not null)
                    foreach (Ballot ballotmunicipality in ballotsmunicipality)
                    {
                        Municipality municipality = parameters.SqliteConnectionMunicipalities.Find<Municipality>(ballotmunicipality.PkMunicipality);
                        TXLSSeats? txlsseats = parameters.Seats?.FirstOrDefault(_seat => string.Equals(_seat.MunicipalityGeo, municipality?.GeoCode, StringComparison.OrdinalIgnoreCase));

                        if (txlsseats?.Rows != null)
                            foreach (TXLSSeatsRow txlsseatsrow in txlsseats.Rows)
                            {
                                bool
                                    isPr = ballotmunicipality.Type!.Contains("pr"),
                                    isWard = ballotmunicipality.Type!.Contains("ward");

                                (int? PartySeats, string? PartyName) = true switch
                                {
                                    true when txlsseatsrow is XLS.RowLGE1 xlsrowlge1 && isPr => ((int?)xlsrowlge1.PRListSeats, xlsrowlge1.PartyName),
                                    true when txlsseatsrow is XLS.RowLGE1 xlsrowlge1 && isWard => ((int?)xlsrowlge1.WardSeats, xlsrowlge1.PartyName),
                                    true when txlsseatsrow is XLS.RowLGE2 xlsrowlge2 => ((int?)xlsrowlge2.TotalPartySeats, xlsrowlge2.PartyName),
                                    true when txlsseatsrow is XLS.RowLGE3 xlsrowlge3 => ((int?)xlsrowlge3.TotalPartySeats, xlsrowlge3.PartyName),

                                    _ => (new int?(), null)
                                };

                                if (PartySeats.HasValue)
                                {
                                    Party party = parameters.SqliteConnection.Table<Party>().AsEnumerable().First(_party => string.Equals(_party.Name, PartyName, StringComparison.OrdinalIgnoreCase));

                                    ballotmunicipality.List_PkParty_Seats = GeneralTable.AddPKPairIfUnique(ballotmunicipality.List_PkParty_Seats, party.Pk, PartySeats.Value, true);
                                    if (ballotmunicipalitypr is not null && ballotmunicipality.Type!.Contains("pr"))
                                        ballotmunicipalitypr.List_PkParty_Seats = GeneralTable.AddPKPairIfUnique(ballotmunicipalitypr.List_PkParty_Seats, party.Pk, PartySeats.Value, true);
                                    if (ballotmunicipalityward is not null && ballotmunicipality.Type!.Contains("ward"))
                                        ballotmunicipalityward.List_PkParty_Seats = GeneralTable.AddPKPairIfUnique(ballotmunicipalityward.List_PkParty_Seats, party.Pk, PartySeats.Value, true);
                                }
                            }
                    }

                parameters.SqliteConnection.Update(ballotmunicipalitypr, typeof(Ballot));
                parameters.SqliteConnection.Update(ballotmunicipalityward, typeof(Ballot));
                parameters.SqliteConnection.UpdateAll(ballotsmunicipality);
            }
        }
    }
}