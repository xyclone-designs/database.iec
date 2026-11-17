using System;
using System.IO;

using XycloneDesigns.Apis.IEC.Tables;

namespace Database.IEC
{
    public static class Paths
    {
		// public static readonly string DirectoryCurrent = Directory.GetCurrentDirectory();
		public static readonly string DirectoryCurrent = Directory.GetParent(Directory.GetCurrentDirectory())?.Parent?.Parent?.FullName!;
        public static readonly string DirectoryInput = Path.Combine(DirectoryCurrent, ".input");
        public static readonly string DirectoryOutput = Path.Combine(DirectoryCurrent, ".output");

        public static string PathElectoralEvent(string basedirectory, ElectoralEvent electoralevent, string extension)
        {
            return PathElectoralEvent(basedirectory, electoralevent, extension, out string _);
        }
        public static string PathElectoralEvent(string basedirectory, ElectoralEvent electoralevent, string extension, out string filename)
        {
            return Path.Combine(basedirectory, filename = string.Format("iec.{0}.[{1}].{2}", electoralevent.Pk switch
            {
                01 => "NE.1994",
                02 => "PE.1994",
                03 => "NE.1999",
                04 => "PE.1999",
                05 => "LGE.2000",
                06 => "NE.2004",
                07 => "PE.2004",
                08 => "LGE.2006",
                09 => "NE.2009",
                10 => "PE.2009",
                11 => "LGE.2011",
                12 => "NE.2014",
                13 => "PE.2014",
                14 => "LGE.2016",
                15 => "NE.2019",
                16 => "PE.2019",
                17 => "LGE.2021",
                18 => "NE.2024",
                19 => "PE.2024",
                20 => "RE.2024",
                21 => "LGE.2026",

                _ => throw new Exception(string.Format("Electoral Event PK '{0}' ?", electoralevent.Pk))

            }, electoralevent.Pk, extension));
        }
    }
}