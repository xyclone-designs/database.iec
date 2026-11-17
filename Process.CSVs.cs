using Database.IEC.Inputs;
using ICSharpCode.SharpZipLib.GZip;
using SQLite;

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;

using XycloneDesigns.Apis.General.Tables;
using XycloneDesigns.Apis.IEC.Tables;

namespace Database.IEC
{
    internal partial class Process
    {
        public static class CSVs
        {
            static Ballot? ElectoralEventBallot = null;
            static Ballot? CurrentBallot = null;
            static VotingDistrict? CurrentVotingDistrict = null;
            static Province? CurrentProvince = null;
            static Party? CurrentParty = null;
            static Ward? CurrentWard = null;
            static Municipality? CurrentMunicipality = null;

            public static void CSV<TCSVRow>(ParametersCSV<TCSVRow> parameters) where TCSVRow : CSV.Row
            {
                Console.WriteLine(parameters.LoggerTag);

                if (parameters.Rows is null)
                    return;
                
                Console.WriteLine("{0} - New Municipalities", parameters.LoggerTag);
                parameters.Municipalities = parameters.SqliteConnectionMunicipalities?.CSVNewMunicipalities(parameters.Logger, parameters.Rows);
                
                Console.WriteLine("{0} - New Parties", parameters.LoggerTag);
                parameters.Parties = parameters.SqliteConnection?.CSVNewParties(parameters.Logger, parameters.Rows);
                
                Console.WriteLine("{0} - New VotingDistricts", parameters.LoggerTag);
                parameters.VotingDistricts = parameters.SqliteConnection?.CSVNewVotingDistricts(parameters.Logger, parameters.Rows);
                
                Console.WriteLine("{0} - New Wards", parameters.LoggerTag); 
                parameters.Wards = parameters.SqliteConnection?.CSVNewWards(parameters.Logger, parameters.Rows);

                Console.WriteLine("{0} - CSVs.CSV", parameters.LoggerTag);

                parameters.Ballots = [];
                parameters.BallotsElectoralEvent = [];

                IOrderedEnumerable<CSV.Row> rowsordered = parameters.Rows.OrderBy(row => row.ProvincePk);
                rowsordered = typeof(TCSVRow) == typeof(CSV.NPE._1999)
                    ? rowsordered.ThenBy(row => row.MunicipalityName)
                    : rowsordered.ThenBy(row => row.MunicipalityGeo);
                rowsordered = rowsordered.ThenBy(row => row.GetWardId());
                rowsordered = rowsordered.ThenBy(row => row.VotingDistrictId);
                rowsordered = rowsordered.ThenBy(row => row.GetBallotType());

                IEnumerator<CSV.Row> rowsorderedenumerator = rowsordered.GetEnumerator();

                for (int index = 0; rowsorderedenumerator.MoveNext(); index++)
                {
                    Console.WriteLine("Row {0} / {1}", index, parameters.Rows.Count);
                    Row(rowsorderedenumerator.Current, parameters);
                
                } if (CurrentBallot?.PkElectoralEvent is not null) parameters.Ballots.Add(CurrentBallot);

                Console.WriteLine("Inserting Event Ballots");

                if (ElectoralEventBallot is not null)
                {
                    if (ElectoralEvent.IsMunicipal(parameters.ElectoralEvent?.Type))
                        ElectoralEventBallot.VotersRegistered = null;

                    if (parameters.SqliteConnection is not null)
                    {
                        ElectoralEventBallot = parameters.SqliteConnection.InsertAndReturn(ElectoralEventBallot);

                        parameters.BallotsElectoralEvent.Add(ElectoralEventBallot);
                        parameters.ElectoralEvent?.List_PkBallot = GeneralTable.AddPKIfUnique(parameters.ElectoralEvent.List_PkBallot, ElectoralEventBallot.Pk);
                    }
                }

                IEnumerable<IGrouping<string, Ballot>> groupedballots = parameters.Ballots.GroupBy(_ballot =>
                {
                    if (string.IsNullOrWhiteSpace(_ballot.Type) || _ballot.PkProvince is null)
                        return "-1";

                    return
                        _ballot.Type.Split('.') is string[] typesplit &&
                        typesplit.Length == 2 &&
                        typesplit[0] == ElectoralEvent.Types.Municipal
                            ? _ballot.Type
                            : string.Format("{0}.{1}", _ballot.Type, _ballot.PkProvince.Value.ToProvinceId());

                }).Where(groupedballot => groupedballot.Key != "-1" && groupedballot.Any());
                IEnumerable<Ballot> eventballots = groupedballots.SelectMany(groupedballot =>
                {
                    IEnumerable<Ballot> ballots = [];
                    bool ismunicipal = groupedballot.Key.Contains(ElectoralEvent.Types.Municipal, StringComparison.OrdinalIgnoreCase);
                    Ballot _eventballot = new() { Type = groupedballot.Key, };
                    Ballot? _municipalityballot = null;

                    foreach (Ballot ballot in groupedballot.OrderBy(_ => _.PkProvince).ThenBy(_ => _.PkMunicipality))
                    {
                        if (ismunicipal)
                        {
                            if (_municipalityballot is null ||
                                (ballot.PkMunicipality is not null && _municipalityballot.PkMunicipality is null) ||
                                (ballot.PkMunicipality is null && _municipalityballot.PkMunicipality is not null) ||
                                (
                                    ballot.PkMunicipality is not null &&
                                    _municipalityballot.PkMunicipality is not null &&
                                    _municipalityballot.PkMunicipality.Value != ballot.PkMunicipality.Value
                                ))
                            {
                                if (_municipalityballot is not null)
                                    ballots = ballots.Append(_municipalityballot);

                                _municipalityballot = new() { Type = groupedballot.Key, };
                            }

                            _municipalityballot.PkProvince ??= ballot.PkProvince;
                            _municipalityballot.PkMunicipality ??= ballot.PkMunicipality;
                            _municipalityballot.PkElectoralEvent ??= ballot.PkElectoralEvent;
                            _municipalityballot.UpdateBallot(ballot);
                        }

                        _eventballot.UpdateBallot(ballot);
                        _eventballot.PkProvince ??= ismunicipal ? null : ballot.PkProvince;
                        _eventballot.PkElectoralEvent ??= ballot.PkElectoralEvent;
                    }

                    ElectoralEventBallot?.UpdatePartyVotes(_eventballot.List_PkParty_Votes);

                    return ballots.Prepend(_eventballot);

                }).OrderBy(_ => _.PkMunicipality.HasValue);

                foreach (Ballot eventballot in eventballots)
                {
                    Ballot? added = parameters.SqliteConnection?.InsertAndReturn(eventballot);

                    if (added is not null)
                        parameters.BallotsElectoralEvent.Add(added);

                    if (ElectoralEvent.IsMunicipal(parameters.ElectoralEvent?.Type))
                    {
                        ElectoralEventBallot?.VotersRegistered = Math.Max(eventballot.VotersRegistered ?? 0, ElectoralEventBallot.VotersRegistered ?? 0);

                        if (added?.PkMunicipality is null)
                            parameters.ElectoralEvent?.List_PkBallot = GeneralTable.AddPKIfUnique(parameters.ElectoralEvent.List_PkBallot, added?.Pk);
                    }
                    else parameters.ElectoralEvent?.List_PkBallot = GeneralTable.AddPKIfUnique(parameters.ElectoralEvent.List_PkBallot, added?.Pk);
                }

                parameters.SqliteConnection?.Update(ElectoralEventBallot);

                if (parameters.SqliteConnection is not null)
                {
                    Console.WriteLine("Updating ElectoralEvent"); parameters.SqliteConnection.Update(parameters.ElectoralEvent);
                    Console.WriteLine("Updating VotingDistricts"); parameters.SqliteConnection.UpdateAll(parameters.VotingDistricts);
                    Console.WriteLine("Updating Wards"); parameters.SqliteConnection.UpdateAll(parameters.Wards);

                    Console.WriteLine("Inserting Ballots");
                    if (parameters.ElectoralEvent?.Pk != 1 && parameters.ElectoralEvent?.Pk != 2)
                        parameters.SqliteConnection.InsertAll(parameters.Ballots);

                    Console.WriteLine("Updating Parties");
                    if (parameters.Parties is not null)
                    {
                        foreach (Party party in parameters.Parties)
                            party.List_PkElectoralEvent = GeneralTable.AddPKIfUnique(party.List_PkElectoralEvent, parameters.ElectoralEvent?.Pk);
                        parameters.SqliteConnection.UpdateAll(parameters.Parties);
                    }
                }

                if (parameters.SqliteConnectionProvinces is not null)
                {
                    Console.WriteLine("Updating Provinces"); parameters.SqliteConnectionProvinces.UpdateAll(parameters.Provinces);
                }

                if (parameters.SqliteConnectionMunicipalities is not null)
                {
                    Console.WriteLine("Updating Municipalities"); parameters.SqliteConnectionMunicipalities.UpdateAll(parameters.Municipalities);
                }

                if (parameters.ElectoralEvent is not null)
                    parameters.ElectoralEvents?.Add(parameters.ElectoralEvent);

                parameters.ExtraAction?.Invoke(parameters);

                if (parameters.ElectoralEvent is not null)
                {
                    string pathdb = Paths.PathElectoralEvent(Paths.DirectoryOutput, parameters.ElectoralEvent, "db");
                    FileInfo pathfileinfo = new(pathdb);

                    using SQLiteIECConnection connection = new(pathdb);

                    if (parameters.SqliteConnection?
                        .Table<Ballot>()
                        .Where(ballot => ballot.PkElectoralEvent == parameters.ElectoralEvent.Pk) is TableQuery<Ballot> ballots)
                    {
                        int[] votingdistrictpks = [.. ballots.Select(_ => _.PkVotingDistrict).OfType<int>()];
                        int[] wardpks = [.. ballots.Select(_ => _.PkWard).OfType<int>()];

                        IEnumerable<VotingDistrict> votingdistricts = parameters.SqliteConnection.Table<VotingDistrict>().AsEnumerable().Where(_ => votingdistrictpks.Contains(_.Pk));
                        IEnumerable<Ward> wards = parameters.SqliteConnection.Table<Ward>().AsEnumerable().Where(_ => wardpks.Contains(_.Pk));

                        connection.InsertAll(ballots);
                        connection.InsertAll(parameters.Parties);
                        connection.Insert(parameters.ElectoralEvent);

                        connection.InsertAll(votingdistricts);
                        connection.InsertAll(wards);
                        connection.Close();
                    }

                    string dbzipfilename = pathfileinfo.ZipFile();
                    string dbgzipfilename = pathfileinfo.GZipFile();

                    File.Delete(pathfileinfo.FullName);
                }
            }

            static void Row<TCSVRow>(CSV.Row row, ParametersCSV<TCSVRow> parameters) where TCSVRow : CSV.Row
            {
                if (CurrentBallot is null || ShouldChangeBallot(
                    row: row,
                    ballot: CurrentBallot,
                    wardid: CurrentWard?.Id,
                    votingdistrictid: CurrentVotingDistrict?.Id,
                    municipalityvalue: typeof(TCSVRow) == typeof(CSV.NPE._1999)
                        ? CurrentMunicipality?.Name
                        : CurrentMunicipality?.GeoCode))
                {
                    if (CurrentBallot?.PkElectoralEvent is not null)
                    {
                        parameters.Ballots ??= [];
                        parameters.Ballots.Add(CurrentBallot);
                        ElectoralEventBallot?.UpdateBallot(CurrentBallot);
                    }

                    Row_Ward(row, parameters);
                    Row_Province(row, parameters);
                    Row_VotingDistrict(row, parameters);
                    Row_Municipality(row, parameters);

                    CurrentVotingDistrict?.PkWard ??= CurrentWard?.Pk;
                    CurrentVotingDistrict?.PkMunicipality ??= CurrentMunicipality?.Pk;
                    CurrentVotingDistrict?.PkProvince ??= row.ProvincePk;

                    CurrentWard?.PkMunicipality ??= CurrentMunicipality?.Pk;
                    CurrentWard?.PkProvince ??= row.ProvincePk;

                    CurrentMunicipality?.PkProvince ??= row.ProvincePk;

                    CurrentBallot = row.AsBallot(ballot =>
                    {
                        ballot.PkElectoralEvent ??= parameters.ElectoralEvent?.Pk;
                        ballot.PkProvince ??= CurrentProvince?.Pk ?? row.ProvincePk;
                        ballot.PkMunicipality ??= CurrentMunicipality?.Pk;
                        ballot.PkWard ??= CurrentWard?.Pk;
                        ballot.PkVotingDistrict ??= CurrentVotingDistrict?.Pk;
                    });

                    ElectoralEventBallot ??= row.AsBallot(ballot =>
                    {
                        ballot.PkElectoralEvent = parameters.ElectoralEvent?.Pk;
                        ballot.PkProvince = null;
                        ballot.PkMunicipality = null;
                        ballot.PkWard = null;
                        ballot.PkVotingDistrict = null;

                        if (parameters.ElectoralEvent?.Type?.Contains(ElectoralEvent.Types.Municipal) ?? false)
                            ballot.Type = ElectoralEvent.Types.Municipal;
                    });
                }

                Row_Party(row, parameters);

                if (CurrentParty is not null && row.PartyVotes.HasValue)
                    CurrentBallot.List_PkParty_Votes = GeneralTable.AddPKPairIfUnique(
                        CurrentBallot.List_PkParty_Votes,
                        CurrentParty.Pk,
                        row.PartyVotes.Value);

            }
            static void Row_Municipality<TCSVRow>(CSV.Row row, ParametersCSV<TCSVRow> parameters) where TCSVRow : CSV.Row
            {
                if (typeof(TCSVRow) == typeof(CSV.NPE._1999))
                {
                    if (row.MunicipalityName is null)
                        CurrentMunicipality = null;
                    else if (CurrentMunicipality is null || string.Equals(CurrentMunicipality.Name, row.MunicipalityName, StringComparison.OrdinalIgnoreCase) is false)
                    {
                        parameters.Municipalities ??= [];

                        if (parameters.Municipalities.Find(_ => string.Equals(_.Name, row.MunicipalityName, StringComparison.OrdinalIgnoreCase)) is Municipality municipality)
                            CurrentMunicipality = municipality;
                        else if (parameters.SqliteConnectionMunicipalities?.Table<Municipality>().AsEnumerable().FirstOrDefault(_ => _.Name == row.MunicipalityName) is Municipality municipalitysql)
                        {
                            CurrentMunicipality = municipalitysql;
                            parameters.Municipalities.Add(municipalitysql);
                        }
                    }
                }
                else
                {
                    if (row.MunicipalityGeo is null)
                        CurrentMunicipality = null;
                    else if (CurrentMunicipality is null || string.Equals(CurrentMunicipality.GeoCode, row.MunicipalityGeo, StringComparison.OrdinalIgnoreCase) is false)
                    {
                        parameters.Municipalities ??= [];

                        if (parameters.Municipalities.Find(_ => string.Equals(_.GeoCode, row.MunicipalityGeo, StringComparison.OrdinalIgnoreCase)) is Municipality municipality)
                            CurrentMunicipality = municipality;
                        else if (parameters.SqliteConnectionMunicipalities?.Table<Municipality>().AsEnumerable().FirstOrDefault(_ => string.Equals(_.GeoCode, row.MunicipalityGeo, StringComparison.OrdinalIgnoreCase)) is Municipality municipalitysql)
                        {
                            CurrentMunicipality = municipalitysql;
                            parameters.Municipalities.Add(municipalitysql);
                        }
                    }
                }
            }
            static void Row_Province<TCSVRow>(CSV.Row row, ParametersCSV<TCSVRow> parameters) where TCSVRow : CSV.Row
            {
                if (row.ProvincePk is null)
                    CurrentProvince = null;
                else if (CurrentProvince is null || CurrentProvince.Pk != row.ProvincePk)
                {
                    parameters.Provinces ??= [];

                    if (parameters.Provinces.Find(currentProvince => currentProvince.Pk == row.ProvincePk) is Province Province)
                        CurrentProvince = Province;
                    else if (parameters.SqliteConnectionProvinces?.Table<Province>().FirstOrDefault(_ => _.Pk == row.ProvincePk) is Province Provincesql)
                    {
                        CurrentProvince = Provincesql;
                        parameters.Provinces.Add(CurrentProvince);
                    }
                }
            }
            static void Row_Party<TCSVRow>(CSV.Row row, ParametersCSV<TCSVRow> parameters) where TCSVRow : CSV.Row
            {
                if (row.PartyName is null)
                    CurrentParty = null;
                else if (CurrentParty is null || string.Equals(CurrentParty.Name, row.PartyName, StringComparison.OrdinalIgnoreCase) is false)
                {
                    parameters.Parties ??= [];

                    if (parameters.Parties.Find(party => string.Equals(party.Name, row.PartyName, StringComparison.OrdinalIgnoreCase)) is Party party)
                        CurrentParty = party;
                    else if (parameters.SqliteConnection?.Table<Party>().AsEnumerable().FirstOrDefault(_ => string.Equals(_.Name, row.PartyName, StringComparison.OrdinalIgnoreCase)) is Party partysql)
                    {
                        CurrentParty = partysql;
                        parameters.Parties.Add(partysql);
                    }
                }
            }
            static void Row_VotingDistrict<TCSVRow>(CSV.Row row, ParametersCSV<TCSVRow> parameters) where TCSVRow : CSV.Row
            {
                if (row.VotingDistrictId is null)
                    CurrentVotingDistrict = null;
                else if (CurrentVotingDistrict is null || CurrentVotingDistrict.Id != row.VotingDistrictId)
                {
                    parameters.VotingDistricts ??= [];

                    if (parameters.VotingDistricts.Find(votingdistrict => votingdistrict.Id == row.VotingDistrictId) is VotingDistrict votingdistrict)
                        CurrentVotingDistrict = votingdistrict;
                    else if (parameters.SqliteConnection?.Table<VotingDistrict>().FirstOrDefault(_ => _.Id == row.VotingDistrictId) is VotingDistrict votingdistrictsql)
                    {
                        CurrentVotingDistrict = votingdistrictsql;
                        parameters.VotingDistricts.Add(CurrentVotingDistrict);
                    }
                }
            }
            static void Row_Ward<TCSVRow>(CSV.Row row, ParametersCSV<TCSVRow> parameters) where TCSVRow : CSV.Row
            {
                if (row.GetWardId() is not string wardid)
                    CurrentWard = null;
                else if (CurrentWard is null || CurrentWard.Id != wardid)
                {
                    parameters.Wards ??= [];

                    if (parameters.Wards.Find(ward => ward.Id == wardid) is Ward ward)
                        CurrentWard = ward;
                    else if (parameters.SqliteConnection?.Table<Ward>().FirstOrDefault(_ => _.Id == wardid) is Ward wardsql)
                    {
                        CurrentWard = wardsql;
                        parameters.Wards.Add(CurrentWard);
                    }
                }
            }

            static bool ShouldChangeBallot<TCSVRow>(TCSVRow row, Ballot? ballot, string? votingdistrictid, string? wardid, string? municipalityvalue) where TCSVRow : CSV.Row
            {
                if (ballot is null) return true;

                bool change = false;
                CSV.NPE._1999? csvnpe1999 = row as CSV.NPE._1999;
                CSV.RowLGE? csvrowlge = row as CSV.RowLGE;
                CSV.RowNPE2? csvrownpe2 = row as CSV.RowNPE2;

                if (csvrowlge is not null)
                    change =
                        (ballot.Type is null && csvrowlge.BallotType is not null) ||
                        (ballot.Type is not null && csvrowlge.BallotType is null) ||
                        (string.Equals(ballot.Type, csvrowlge.BallotType) is false);

                if (change) return change;

                change =
                    (votingdistrictid is null && row.VotingDistrictId is not null) ||
                    (votingdistrictid is not null && row.VotingDistrictId is null) ||
                    (Equals(votingdistrictid, row.VotingDistrictId) is false);

                if (change) return change;

                if (csvrowlge is not null)
                    change =
                        (wardid is null && csvrowlge.WardId is not null) ||
                        (wardid is not null && csvrowlge.WardId is null) ||
                        (Equals(wardid, csvrowlge.WardId) is false);
                else if (csvrownpe2 is not null)
                    change =
                        (wardid is null && csvrownpe2.WardId is not null) ||
                        (wardid is not null && csvrownpe2.WardId is null) ||
                        (Equals(wardid, csvrownpe2.WardId) is false);

                if (change) return change;

                if (csvnpe1999 is not null)
                    change =
                        (municipalityvalue is null && csvnpe1999.MunicipalityName is not null) ||
                        (municipalityvalue is not null && csvnpe1999.MunicipalityName is null) ||
                        (string.Equals(municipalityvalue, csvnpe1999.MunicipalityName) is false);
                else change =
                        (municipalityvalue is null && row.MunicipalityGeo is not null) ||
                        (municipalityvalue is not null && row.MunicipalityGeo is null) ||
                        (string.Equals(municipalityvalue, row.MunicipalityGeo) is false);

                if (change) return change;

                change =
                    (ballot.PkProvince is null && row.ProvincePk is not null) ||
                    (ballot.PkProvince is not null && row.ProvincePk is null) ||
                    (ballot.PkProvince != row.ProvincePk);

                return change;
            }
        }
    }
}