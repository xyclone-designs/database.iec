using Database.IEC.Inputs;

using ICSharpCode.SharpZipLib.GZip;

using Newtonsoft.Json.Linq;

using SQLite;

using System;
using System.Data;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;

using XycloneDesigns.Apis.IEC.Tables;
using XycloneDesigns.Apis.General.Tables;

namespace Database.IEC
{
    internal partial class Program
    {
		static void Main(string[] args)
		{
            int[] pksElectoralEvent =
            [
                 01,
                 02,
                 03,
                 04,
                 05,
                 06,
                 07,
                 08,
                 09,
                 10,
                 11,
                 12,
                 13,
                 14,
                 15,
                 16,
                 17,
                 18,
                 19,
                 20,
                21,
            ];

            if (Directory.Exists(Paths.DirectoryOutput) is false) Directory.CreateDirectory(Paths.DirectoryOutput);

			string 
                dbname = "iec.db", 
                dbnameversioned = "iec.1.db", 
                dbmunicipalitiesname = "municipalities.db", 
                dbprovincesname = "provinces.db", 
                logname = "log.txt";

			string 
                dbpath = Path.Combine(Paths.DirectoryOutput, dbname), 
                dbmunicipalitiespath = Path.Combine(Paths.DirectoryOutput, dbmunicipalitiesname), 
                dbprovincespath = Path.Combine(Paths.DirectoryOutput, dbprovincesname), 
                dbpathversioned = Path.Combine(Paths.DirectoryOutput, dbnameversioned), 
                logpath = Path.Combine(Paths.DirectoryOutput, logname), 
                datapath = Path.Combine(Paths.DirectoryCurrent, ".input", "data.zip");

			if (File.Exists(dbpath)) File.Delete(dbpath);
            if (File.Exists(dbpathversioned)) File.Delete(dbpathversioned);
            if (File.Exists(logpath)) File.Delete(logpath);

            if (Path.Combine(Paths.DirectoryInput, dbmunicipalitiesname) is string _dbmunicipalitiespath && 
                File.Exists(_dbmunicipalitiespath)) File.Copy(_dbmunicipalitiespath, dbmunicipalitiespath);
			if (Path.Combine(Paths.DirectoryInput, dbprovincesname) is string _dbprovincespath && 
                File.Exists(_dbprovincespath)) File.Copy(_dbprovincespath, dbprovincespath);

			if (File.Exists(logpath)) File.Delete(logpath);

            bool dbpathupdate = false;
            FileInfo dbpathfileinfo = new (dbpath);

            using FileStream datastream = File.OpenRead(datapath);
            using FileStream logfilestream = File.Open(logpath, FileMode.OpenOrCreate);
            using StreamWriter logstreamwriter = new(logfilestream);
            using ZipArchive datazip = new(datastream);

			new SQLiteIECConnection(dbpathversioned).Close();

            if (dbpathfileinfo.Exists is false)
            {
                if (dbpathfileinfo.ZipFilePath() is string dbpathzipfilepath && File.Exists(dbpathzipfilepath))
                {
                    using Stream dbpathzipstream = File.OpenRead(dbpathzipfilepath);
                    using ZipArchive dbpathziparchive = new(dbpathzipstream);

                    dbpathziparchive.ExtractToDirectory(Paths.DirectoryOutput);

                    dbpathupdate = true;
                } 
                else if (dbpathfileinfo.GZipFilePath() is string dbpathgzipfilepath && File.Exists(dbpathgzipfilepath))
                {
                    using Stream dbpathgzipstream = File.OpenRead(dbpathgzipfilepath);
                    using Stream dbpathstream = File.OpenWrite(dbpath);

                    GZip.Decompress(dbpathgzipstream, dbpathstream, true);

                    dbpathupdate = true;
                }
            }

            JArray apifiles = [];
			List<ElectoralEvent> electoralevents = [];
			Process.Parameters parameters = new()
            {
				Logger = logstreamwriter,

				ElectoralEvents = [],
                Parties = [],
                Provinces = [],
                Municipalities = [],
                VotingDistricts = [],
                Wards = [],

				SqliteConnection = new SQLiteIECConnection(dbpath),
				SqliteConnectionMunicipalities = new SQLiteConnection(dbmunicipalitiespath),
				SqliteConnectionProvinces = new SQLiteConnection(dbprovincespath),
			};

			parameters.SqliteConnectionMunicipalities.CreateTable<Municipality>();
			parameters.SqliteConnectionProvinces.CreateTable<Province>();

            if (parameters.SqliteConnectionProvinces is not null)
                datazip.ReadDataProvinces(parameters.SqliteConnectionProvinces, parameters.Logger);

            if (parameters.SqliteConnection is not null)
            {
                if (dbpathupdate is false)
                    datazip.ReadDataParties(parameters.SqliteConnection, logstreamwriter);

                datazip.ReadDataElectoralEvents(parameters.SqliteConnection, logstreamwriter);

                electoralevents = [.. parameters.SqliteConnection.Table<ElectoralEvent>()];
            }
            else
            {
                using SQLiteIECConnection _sqliteconnection = new(dbpath);

                if (dbpathupdate is false)
                    datazip.ReadDataParties(_sqliteconnection, logstreamwriter);

                datazip.ReadDataElectoralEvents(_sqliteconnection, logstreamwriter);

                electoralevents = [.. _sqliteconnection.Table<ElectoralEvent>()];
            }

            // 1994 National
            if (pksElectoralEvent.Contains(01)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NE._1994>(parameters)
			    {
				    LoggerTag = nameof(CSV.NE._1994),
                    ElectoralEvent = electoralevents.First(CSV.NE._1994.IsElectoralEvent),
                    Rows = [.. CSV.NE._1994.Rows()],
			    });

			// 1994 Provincial
			if (pksElectoralEvent.Contains(02)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.PE._1994>(parameters)
			    {
				    LoggerTag = nameof(CSV.PE._1994),
                    ElectoralEvent = electoralevents.First(CSV.PE._1994.IsElectoralEvent),
                    Rows = [.. CSV.PE._1994.Rows()],
                });

            // 1999 National
            if (pksElectoralEvent.Contains(03))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NPE._1999>(parameters)
                {
                    LoggerTag = nameof(CSV.NPE._1999),
                    ElectoralEvent = electoralevents.First(CSV.NPE._1999.IsElectoralEventNE),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.NPE._1999>(logstreamwriter, datazip.EntriesThatEndWith("1999 NPE.csv"))
                            .Where(_ => _.GetBallotType() == ElectoralEvent.Types.National)
                    ],
                });

            // 1999 Provincial
            if (pksElectoralEvent.Contains(04))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NPE._1999>(parameters)
                {
                    LoggerTag = nameof(CSV.NPE._1999),
                    ElectoralEvent = electoralevents.First(CSV.NPE._1999.IsElectoralEventPE),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.NPE._1999>(logstreamwriter, datazip.EntriesThatEndWith("1999 NPE.csv"))
                            .Where(_ => _.GetBallotType() == ElectoralEvent.Types.Provincial)
                    ],
                });

            // 2000 Municipal
            if (pksElectoralEvent.Contains(05)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.LGE._2000>(parameters)
			{
				LoggerTag = "LGE2000", 
                ElectoralEvent = electoralevents.First(CSV.LGE._2000.IsElectoralEvent),
				Rows = [.. CSV.Factory.Rows<CSV.LGE._2000>(logstreamwriter, datazip.EntriesThatEndWith("2000 LGE.csv"))],
				ExtraAction = parametersextra =>
                {
                    if (parametersextra.SqliteConnection is null || parametersextra.ElectoralEvent is null)
                        return;

                    Process.XLSs.XLS<XLS.LGE._2000, XLS.LGE._2000.Row>(new Process.ParametersXLS<XLS.LGE._2000>(parametersextra)
                    {
                        Seats = [.. XLS.Factory.Seats(datazip, "LGE2000", dataset => new XLS.LGE._2000(dataset))]
                    });
                    
					ElectoralEventLGEUpdate(parametersextra.SqliteConnection, parametersextra.ElectoralEvent, parametersextra.SqliteConnection.Table<Ballot>());
				}
			});

            // 2004 National
            if (pksElectoralEvent.Contains(06))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NPE._2004>(parameters)
                {
                    LoggerTag = nameof(CSV.NPE._2004),
                    ElectoralEvent = electoralevents.First(CSV.NPE._2004.IsElectoralEventNE),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.NPE._2004>(logstreamwriter, datazip.EntriesThatEndWith("2004 NPE.csv"))
                            .Where(_ => _.GetBallotType() == ElectoralEvent.Types.National)
                    ],
                });

            // 2004 Provincial
            if (pksElectoralEvent.Contains(07))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NPE._2004>(parameters)
                {
                    LoggerTag = nameof(CSV.NPE._2004),
                    ElectoralEvent = electoralevents.First(CSV.NPE._2004.IsElectoralEventPE),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.NPE._2004>(logstreamwriter, datazip.EntriesThatEndWith("2004 NPE.csv"))
                            .Where(_ => _.GetBallotType() == ElectoralEvent.Types.Provincial)
                    ],
                });

            // 2006 Municipal
            if (pksElectoralEvent.Contains(08)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.LGE._2006>(parameters)
			{
				LoggerTag = "LGE2006", 
                ElectoralEvent = electoralevents.First(CSV.LGE._2006.IsElectoralEvent),
				Rows = [..CSV.Factory.Rows<CSV.LGE._2006>(logstreamwriter, datazip.EntriesThatEndWith("2006 LGE.csv"))],
				ExtraAction = parametersextra =>
				{
					if (parametersextra.SqliteConnection is null || parametersextra.ElectoralEvent is null)
						return;

                    Process.XLSs.XLS<XLS.LGE._2006, XLS.LGE._2006.Row>(new Process.ParametersXLS<XLS.LGE._2006>(parametersextra)
                    {
                        Seats = [.. XLS.Factory.Seats(datazip, "LGE2006", dataset => new XLS.LGE._2006(dataset))]
                    });
                    
					ElectoralEventLGEUpdate(parametersextra.SqliteConnection, parametersextra.ElectoralEvent, parametersextra.SqliteConnection.Table<Ballot>());
				}
			});

            // 2009 National
            if (pksElectoralEvent.Contains(09))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NPE._2009>(parameters)
                {
                    LoggerTag = nameof(CSV.NPE._2009),
                    ElectoralEvent = electoralevents.First(CSV.NPE._2009.IsElectoralEventNE),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.NPE._2009>(logstreamwriter, datazip.EntriesThatEndWith("2009 NPE.csv"))
                            .Where(_ => _.GetBallotType() == ElectoralEvent.Types.National)
                    ],
                });

            // 2009 Provincial
            if (pksElectoralEvent.Contains(10))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NPE._2009>(parameters)
                {
                    LoggerTag = nameof(CSV.NPE._2009),
                    ElectoralEvent = electoralevents.First(CSV.NPE._2009.IsElectoralEventPE),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.NPE._2009>(logstreamwriter, datazip.EntriesThatEndWith("2009 NPE.csv"))
                            .Where(_ => _.GetBallotType() == ElectoralEvent.Types.Provincial)
                    ],
                });


            // 2011 Municipal
            if (pksElectoralEvent.Contains(11)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.LGE._2011>(parameters)
			    {
				    LoggerTag = "LGE2011", 
                    ElectoralEvent = electoralevents.First(CSV.LGE._2011.IsElectoralEvent),
				    Rows = [.. CSV.Factory.Rows<CSV.LGE._2011>(logstreamwriter, datazip.EntriesThatEndWith("2011 LGE.csv"))],
				    ExtraAction = parametersextra =>
				    {
					    if (parametersextra.SqliteConnection is null || parametersextra.ElectoralEvent is null)
						    return;

                        Process.XLSs.XLS<XLS.LGE._2011, XLS.LGE._2011.Row>(new Process.ParametersXLS<XLS.LGE._2011>(parametersextra)
                        {
                            Seats = [.. XLS.Factory.Seats(datazip, "LGE2011", dataset => new XLS.LGE._2011(dataset))]
                        });

					    ElectoralEventLGEUpdate(parametersextra.SqliteConnection, parametersextra.ElectoralEvent, parametersextra.SqliteConnection.Table<Ballot>());
				    }
			    });

            // 2014 National
            if (pksElectoralEvent.Contains(12))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NPE._2014>(parameters)
                {
                    LoggerTag = nameof(CSV.NPE._2014),
                    ElectoralEvent = electoralevents.First(CSV.NPE._2014.IsElectoralEventNE),
                    Rows = 
                    [..
                        CSV.Factory
                            .Rows<CSV.NPE._2014>(logstreamwriter, datazip.EntriesThatEndWith("2014 NPE.csv"))
                            .Where(_ => _.GetBallotType() == ElectoralEvent.Types.National)
                    ],
                });

            // 2014 Provincial
            if (pksElectoralEvent.Contains(13))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NPE._2014>(parameters)
                {
                    LoggerTag = nameof(CSV.NPE._2014),
                    ElectoralEvent = electoralevents.First(CSV.NPE._2014.IsElectoralEventPE),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.NPE._2014>(logstreamwriter, datazip.EntriesThatEndWith("2014 NPE.csv"))
                            .Where(_ => _.GetBallotType() == ElectoralEvent.Types.Provincial)
                    ],
                });

            // 2016 Municipal
            if (pksElectoralEvent.Contains(14))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.LGE._2016>(parameters)
                {
                    LoggerTag = "LGE2016",
                    ElectoralEvent = electoralevents.First(CSV.LGE._2016.IsElectoralEvent),
                    Rows =
                    [..
                        CSV.Factory.Rows<CSV.LGE._2016>(logstreamwriter, datazip.EntriesThatEndWith(
                            "2016 LGE EC.csv",
                            "2016 LGE FS.csv",
                            "2016 LGE GP.csv",
                            "2016 LGE KZN.csv",
                            "2016 LGE LIM.csv",
                            "2016 LGE MP.csv",
                            "2016 LGE NC.csv",
                            "2016 LGE NW.csv",
                            "2016 LGE WP.csv"))
                    ],
                    ExtraAction = parametersextra =>
                    {
                        if (parametersextra.SqliteConnection is null || parametersextra.ElectoralEvent is null)
                            return;
                        
                        Process.XLSs.XLS<XLS.LGE._2016, XLS.LGE._2016.Row>(new Process.ParametersXLS<XLS.LGE._2016>(parametersextra)
                        {
                            Seats = [.. XLS.Factory.Seats(datazip, "LGE2016", dataset => new XLS.LGE._2016(dataset))]
                        });

                        ElectoralEventLGEUpdate(parametersextra.SqliteConnection, parametersextra.ElectoralEvent, parametersextra.SqliteConnection.Table<Ballot>());
                    }
                });

            // 2019 National
            if (pksElectoralEvent.Contains(15)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NE._2019>(parameters)
			    {
				    LoggerTag = nameof(CSV.NE._2019),
                    ElectoralEvent = electoralevents.First(CSV.NE._2019.IsElectoralEvent),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.NE._2019>(logstreamwriter, datazip.EntriesThatEndWith("2019 NE.csv"))
                            .Where(_ => _.Line is null || _.Line.Contains("Out of Country") is false)
                    ]
			    });

            // 2019 Provincial
            if (pksElectoralEvent.Contains(16)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.PE._2019>(parameters)
			    {
				    LoggerTag = nameof(CSV.PE._2019),
                    ElectoralEvent = electoralevents.First(CSV.PE._2019.IsElectoralEvent),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.PE._2019>(logstreamwriter, datazip.EntriesThatEndWith("2019 PE.csv"))
                            .Where(_ => _.Line is null || _.Line.Contains("Out of Country") is false)
                    ]
                });

			// 2021 Municipal
			if (pksElectoralEvent.Contains(17))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.LGE._2021>(parameters)
                {
                    LoggerTag = "LGE2021",
                    ElectoralEvent = electoralevents.First(CSV.LGE._2021.IsElectoralEvent),
                    Rows =
                    [..
                        CSV.Factory.Rows<CSV.LGE._2021>(logstreamwriter, datazip.EntriesThatEndWith(
                            "2021 LGE EC.csv",
                            "2021 LGE FS.csv",
                            "2021 LGE GP.csv",
                            "2021 LGE KZN.csv",
                            "2021 LGE LIM.csv",
                            "2021 LGE MP.csv",
                            "2021 LGE NC.csv",
                            "2021 LGE NW.csv",
                            "2021 LGE WP.csv"))
                    ],
                    ExtraAction = parametersextra =>
                    {
                        if (parametersextra.SqliteConnection is null || parametersextra.ElectoralEvent is null)
                            return;

                        Process.XLSs.XLS<XLS.LGE._2021, XLS.LGE._2021.Row>(new Process.ParametersXLS<XLS.LGE._2021>(parametersextra)
                        {
                            Seats = [.. XLS.Factory.Seats(datazip, "LGE2021", dataset => new XLS.LGE._2021(dataset))]
                        });
             
                        ElectoralEventLGEUpdate(parametersextra.SqliteConnection, parametersextra.ElectoralEvent, parametersextra.SqliteConnection.Table<Ballot>());
                    }
                });
            
            // 2024 National
            if (pksElectoralEvent.Contains(18)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.NE._2024>(parameters)
			    {
				    LoggerTag = nameof(CSV.NE._2024),
                    ElectoralEvent = electoralevents.First(CSV.NE._2024.IsElectoralEvent),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.NE._2024>(logstreamwriter, datazip.EntriesThatEndWith("2024 NE.csv"))
                            .Where(_ => _.Line is null || _.Line.Contains("Out of Country") is false)
                    ]
                });

			// 2024 Provincial
			if (pksElectoralEvent.Contains(19)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.PE._2024>(parameters)
			    {
				    LoggerTag = nameof(CSV.PE._2024),
                    ElectoralEvent = electoralevents.First(CSV.PE._2024.IsElectoralEvent),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.PE._2024>(logstreamwriter, datazip.EntriesThatEndWith("2024 PE.csv"))
                            .Where(_ => _.Line is null || _.Line.Contains("Out of Country") is false)
                    ]
			    });

			// 2024 Regional
			if (pksElectoralEvent.Contains(20)) 
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.RE._2024>(parameters)
			    {
				    LoggerTag = nameof(CSV.RE._2024),
                    ElectoralEvent = electoralevents.First(CSV.RE._2024.IsElectoralEvent),
                    Rows =
                    [..
                        CSV.Factory
                            .Rows<CSV.RE._2024>(logstreamwriter, datazip.EntriesThatEndWith("2024 RE.csv"))
                            .Where(_ => _.Line is null || _.Line.Contains("Out of Country") is false)
                    ]
                });

			// 2026 Municipal
			if (pksElectoralEvent.Contains(21))
                Process.CSVs.CSV(new Process.ParametersCSV<CSV.LGE._2026>(parameters)
                {
                    LoggerTag = "LGE2026",
                    ElectoralEvent = electoralevents.First(CSV.LGE._2026.IsElectoralEvent),
                    Rows =
                    [..
                        CSV.Factory.Rows<CSV.LGE._2026>(logstreamwriter, datazip.EntriesThatEndWith(
                            "2026 LGE EC.csv",
                            "2026 LGE FS.csv",
                            "2026 LGE GP.csv",
                            "2026 LGE KZN.csv",
                            "2026 LGE LIM.csv",
                            "2026 LGE MP.csv",
                            "2026 LGE NC.csv",
                            "2026 LGE NW.csv",
                            "2026 LGE WP.csv"))
                    ],
                    ExtraAction = parametersextra =>
                    {
                        if (parametersextra.SqliteConnection is null || parametersextra.ElectoralEvent is null)
                            return;

                        Process.XLSs.XLS<XLS.LGE._2026, XLS.LGE._2026.Row>(new Process.ParametersXLS<XLS.LGE._2026>(parametersextra)
                        {
                            Seats = [.. XLS.Factory.Seats(datazip, "LGE2026", dataset => new XLS.LGE._2026(dataset))]
                        });
                        
                        ElectoralEventLGEUpdate(parametersextra.SqliteConnection, parametersextra.ElectoralEvent, parametersextra.SqliteConnection.Table<Ballot>());
                    }
                });

			logfilestream.Close();

			parameters.SqliteConnection?.Close();
			parameters.SqliteConnectionProvinces?.Close();
			parameters.SqliteConnectionMunicipalities?.Close();

			string zipfilename = dbpathfileinfo.ZipFile();
            string gzipfilename = dbpathfileinfo.GZipFile();

			apifiles.Add(zipfilename.Split('\\').Last(), null);
			apifiles.Add(gzipfilename.Split('\\').Last(), null);

			string apifilesjson = apifiles.ToString();
			string apifilespath = Path.Combine(Paths.DirectoryOutput, "index.json");

			using FileStream apifilesfilestream = File.OpenWrite(apifilespath);
			using StreamWriter apifilesstreamwriter = new(apifilesfilestream);

			apifilesstreamwriter.Write(apifilesjson);
			apifilesstreamwriter.Close();
			apifilesfilestream.Close();

            new FileInfo(logpath).ZipFile();

			File.Delete(dbpath);
			File.Delete(logpath);
		}
		
        public static void ElectoralEventLGEUpdate(SQLiteConnection sqliteconnection, ElectoralEvent electoralevent, IEnumerable<Ballot> ballots)
        {
            foreach (IGrouping<int?, Ballot> municipalityBallots in ballots.Where(ballot =>
			{
				return 
					ballot.PkElectoralEvent == electoralevent.Pk &&
					ballot.PkProvince != null &&
					ballot.PkMunicipality != null &&
					ballot.PkWard == null &&
					ballot.PkVotingDistrict == null &&
					ballot.List_PkParty_Votes != null;

            }).GroupBy(ballot => ballot.PkMunicipality)) if (municipalityBallots.Key.HasValue)
            {
                Dictionary<int, int> List_PkParty_Votes = [];

                foreach (int[] municipality_List_PkParty_Votes in municipalityBallots.SelectMany(municipalityBallot =>
                {
                    return municipalityBallot.List_PkParty_Votes?
                        .Split(',')
                        .Select(_ =>
                        {
                            string[] split = _.Split(':');

                            return new int[]
                            {
                                int.Parse(split[0]),
                                int.Parse(split[1])
                            };

                        }) ?? [];

                })) 
                    if (List_PkParty_Votes.ContainsKey(municipality_List_PkParty_Votes[0]))
                        List_PkParty_Votes[municipality_List_PkParty_Votes[0]] += municipality_List_PkParty_Votes[1];
                    else List_PkParty_Votes.Add(municipality_List_PkParty_Votes[0], municipality_List_PkParty_Votes[1]);

                if (List_PkParty_Votes.OrderByDescending(kvp => kvp.Value).Select(kvp => kvp.Key).FirstOrDefault() is int pkParty)
                    electoralevent.List_PkMunicipality_PkParty = GeneralTable.AddPKPairIfUnique(
                        value: pkParty,
                        addtoifpresent: false,
                        pk: municipalityBallots.Key.Value,
                        pkPairs: electoralevent.List_PkMunicipality_PkParty);
			}

            sqliteconnection.Update(electoralevent);
		}
    }

	public static class Extensions
	{
		public static void Add(this JArray jarray, string filename, ElectoralEvent? electoralevent)
		{
			string description = filename.Split('.').Last() switch
			{
				"zip" => "zipped ",
				"gz" => "g-zipped ",

				_ => string.Empty
			};

			jarray.Add(new JObject
			{
				{ "DateCreated", DateTime.Now.ToString("dd-MM-yyyy") },
				{ "DateEdited", DateTime.Now.ToString("dd-MM-yyyy") },
				{ "Name", filename.Split('/').Last() },
				{ "Url", string.Format("https://raw.githubusercontent.com/xyclone-designs/database.iec/refs/heads/main/.output/{0}", filename) },
				{ "Description", true switch
					{
						true when electoralevent is not null
							=> string.Format("individual {0} database for {1} elections held on {2}", description, electoralevent.Type, electoralevent.Date),

						_ => string.Format("{0} database", description)
					}
				}
			});
		}
	}
}