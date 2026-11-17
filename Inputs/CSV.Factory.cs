using System;
using System.Collections.Generic;
using System.IO;

namespace Database.IEC.Inputs
{
    public static partial class CSV
    {
        public static class Factory
        {
            public static IEnumerable<TCSVRow> Rows<TCSVRow>(StreamWriter log, IEnumerable<Stream> streams) where TCSVRow : Row
            {
                return Rows<TCSVRow>(log, [.. streams]);
            }
            public static IEnumerable<TCSVRow> Rows<TCSVRow>(StreamWriter log, params Stream[] streams) where TCSVRow : Row
            {
                foreach (Stream stream in streams)
                {
                    using StreamReader streamReader = new(stream);

                    log.WriteLine();
                    streamReader.ReadLine();

                    for (int linecurrent = 1; streamReader.ReadLine() is string line && string.IsNullOrWhiteSpace(line) is false; linecurrent++)
                    {
                        TCSVRow? row = default;
                        string[] columns = line.Split(',');

                        try
                        {
                            row = true switch
                            {
                                true when typeof(TCSVRow) == typeof(NE._1994) => new NE._1994(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(PE._1994) => new PE._1994(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(NPE._1999) => new NPE._1999(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(LGE._2000) => new LGE._2000(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(NPE._2004) => new NPE._2004(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(LGE._2006) => new LGE._2006(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(NPE._2009) => new NPE._2009(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(LGE._2011) => new LGE._2011(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(NPE._2014) => new NPE._2014(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(LGE._2016) => new LGE._2016(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(NE._2019) => new NE._2019(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(PE._2019) => new PE._2019(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(LGE._2021) => new LGE._2021(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(NE._2024) => new NE._2024(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(PE._2024) => new PE._2024(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(RE._2024) => new RE._2024(line) { LineNumber = linecurrent } as TCSVRow,
                                true when typeof(TCSVRow) == typeof(LGE._2026) => new LGE._2026(line) { LineNumber = linecurrent } as TCSVRow,

                                _ => throw new Exception(),
                            };
                        }
                        catch (Exception ex) { log.WriteLine("[{0}]: Error = '{1}'", linecurrent, ex.Message); }

                        if (row is not null)
                            yield return row;
                    }
                }
            }
        }
    }
}