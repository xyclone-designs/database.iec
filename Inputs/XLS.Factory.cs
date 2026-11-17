using ExcelDataReader;

using System;
using System.Collections.Generic;
using System.Data;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Text;

namespace Database.IEC.Inputs
{
	public static partial class XLS
    {
        public static class Factory
        {
            public static IEnumerable<TXLSSeats> Seats<TXLSSeats>(ZipArchive datazip, string prefix, Func<DataSet, TXLSSeats> create) where TXLSSeats : XLS.Seats
            {
                Encoding.RegisterProvider(CodePagesEncodingProvider.Instance);

                foreach (ZipArchiveEntry entry in datazip.Entries
                    .Where(entry =>
                    {
                        return
                            entry.FullName.StartsWith("lge-seats") &&
                            entry.FullName.Contains(prefix) &&
                            entry.FullName.EndsWith(".xls");
                    }))
                {
                    using Stream entrystream = entry.Open();
                    using MemoryStream entrymemorystream = new();
                    entrystream.CopyTo(entrymemorystream);
                    using IExcelDataReader exceldatareader = ExcelReaderFactory.CreateReader(entrymemorystream);
                    using DataSet dataset = exceldatareader.AsDataSet();

                    TXLSSeats seats = create.Invoke(dataset);

                    seats.MunicipalityGeo = CSV.Utils.RowToMunicipalityGeo(entry.FullName.Split('\\', '.', '_')[^2]);

                    yield return seats;
                }
            }
        }
    }
}