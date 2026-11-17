using System.Text;

namespace System
{
    public static class SystemExtensions
    {
        public static string? Clean(this string text)
        {
            if (text.Length == 1 && text == "_")
                return null;

            if (text.Equals("null", StringComparison.OrdinalIgnoreCase))
                return null;

            return text
                .Trim(' ', '"')
                .Replace("%", string.Empty)
                .Replace("  ", " ")
                .Replace("   ", " ")
                .Replace("    ", " ");
        }
        public static string Titlelise(this string title)
        {
            title = title.ToUpper();
            StringBuilder stringBuilder = new();
            for (int index = 0, ff = -1; index < title.Length; index++)
            {
                stringBuilder.Append(ff == -1 ? title[index] : char.ToLower(title[index]));
                ff = title[index] == ' ' || title[index] == '/' || title[index] == '\\' || title[index] == '-' || title[index] == '['
                    ? -1
                    : 0;
            }

            title = stringBuilder.ToString()
                .Replace("(sa)", "(SA)");

            if (title.EndsWith(" dc", StringComparison.OrdinalIgnoreCase))
                title = string.Join("", title[0..^3]) + " DC";
            else if (title.EndsWith(" np", StringComparison.OrdinalIgnoreCase))
                title = string.Join("", title[0..^3]) + " NP";
            else if (title.EndsWith(" sa", StringComparison.OrdinalIgnoreCase))
                title = string.Join("", title[0..^3]) + " SA";

            return title;
        }

        public static string ToProvinceId(this int pk)
        {
            return pk switch
            {
                1 => "EC",
                2 => "FS",
                3 => "GT",
                4 => "KZN",
                5 => "LIM",
                6 => "MP",
                7 => "NW",
                8 => "NC",
                9 => "WC",

                _ => throw new Exception(string.Format("Province pk what {0} ???", pk))
            };
        }
    }
}