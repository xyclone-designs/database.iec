using Database.IEC.Inputs;

using SQLite;

using System;
using System.Collections.Generic;
using System.IO;

using XycloneDesigns.Apis.IEC.Tables;
using XycloneDesigns.Apis.General.Tables;

namespace Database.IEC
{
    internal partial class Process
    {
        public class Parameters 
        {
            public List<Ballot>? Ballots { get; set; }
            public List<Ballot>? BallotsElectoralEvent { get; set; }
            public List<ElectoralEvent>? ElectoralEvents { get; set; }
            public List<Party>? Parties { get; set; }
            public List<Municipality>? Municipalities { get; set; }
            public List<Province>? Provinces { get; set; }
            public List<VotingDistrict>? VotingDistricts { get; set; }
            public List<Ward>? Wards { get; set; }

            public SQLiteIECConnection? SqliteConnection { get; set; }
            public SQLiteConnection? SqliteConnectionMunicipalities { get; set; }
            public SQLiteConnection? SqliteConnectionProvinces { get; set; }

            public StreamWriter? Logger { get; set; }
            public string? LoggerTag { get; set; }
        }
        public class ParametersCSV<TCSVRow> : Parameters where TCSVRow : CSV.Row
        {
			public ParametersCSV() { }
			public ParametersCSV(Parameters parameters)
			{
				Ballots = parameters.Ballots;
				BallotsElectoralEvent = parameters.BallotsElectoralEvent;
				ElectoralEvents = parameters.ElectoralEvents;
				Parties = parameters.Parties;
				Municipalities = parameters.Municipalities;
				Provinces = parameters.Provinces;
				VotingDistricts = parameters.VotingDistricts;
				Wards = parameters.Wards;

				SqliteConnection = parameters.SqliteConnection;
				SqliteConnectionMunicipalities = parameters.SqliteConnectionMunicipalities;
				SqliteConnectionProvinces = parameters.SqliteConnectionProvinces;

				Logger = parameters.Logger;
				LoggerTag = parameters.LoggerTag;
			}

			public ElectoralEvent? ElectoralEvent { get; set; }
			public List<TCSVRow>? Rows { get; set; }

			public Action<ParametersCSV<TCSVRow>>? ExtraAction { get; set; }
		}
        public class ParametersXLS<TXLSSeats> : Parameters where TXLSSeats : XLS.Seats
        {
			public ParametersXLS() { }
			public ParametersXLS(Parameters parameters)
			{
				Ballots = parameters.Ballots;
				BallotsElectoralEvent = parameters.BallotsElectoralEvent;
				ElectoralEvents = parameters.ElectoralEvents;
				Parties = parameters.Parties;
				Municipalities = parameters.Municipalities;
				Provinces = parameters.Provinces;
				VotingDistricts = parameters.VotingDistricts;
				Wards = parameters.Wards;

				SqliteConnection = parameters.SqliteConnection;
				SqliteConnectionMunicipalities = parameters.SqliteConnectionMunicipalities;
				SqliteConnectionProvinces = parameters.SqliteConnectionProvinces;

				Logger = parameters.Logger;
				LoggerTag = parameters.LoggerTag;
			}

			public ElectoralEvent? ElectoralEvent { get; set; }
			public List<TXLSSeats>? Seats { get; set; }

			public Action<ParametersXLS<TXLSSeats>>? ExtraAction { get; set; }
		}
	}
}