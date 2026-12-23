
using Kusto.Cloud.Platform.Utils;
using Newtonsoft.Json;
using System.Text;

namespace Opc.Ua.Data.Processor
{
    public class WattTimeClient
    {
        // shared for the lifetime of the process: creating a client per call leaks its handler and pooled connections
        private static readonly HttpClient _webClient = new HttpClient(new SocketsHttpHandler()
        {
            PooledConnectionLifetime = TimeSpan.FromMinutes(15) // pick up DNS changes
        });

        public static async Task<CarbonIntensityQueryResult> GetCarbonIntensity(string latitude, string longitude)
        {
            CarbonIntensityQueryResult intensity = new()
            {
                data = new CarbonData[1]
            };
            intensity.data[0] = new CarbonData();
            intensity.data[0].intensity = new CarbonIntensity();

            string watttimeUser = Environment.GetEnvironmentVariable("WATTTIME_USER");
            if (!string.IsNullOrEmpty(watttimeUser))
            {
                try
                {
                    // read current carbon intensity from the WattTime service at https://api2.watttime.org/v2

                    // login
                    string watttimePassword = Environment.GetEnvironmentVariable("WATTTIME_PASSWORD");
                    string token = await GetStringAsync("https://api.watttime.org/login", "Basic " + Convert.ToBase64String(Encoding.UTF8.GetBytes(watttimeUser + ":" + watttimePassword))).ConfigureAwait(false);
                    token = token.TrimStart("{\"token\":\"").TrimEnd("\"}");

                    // now use bearer token returned previously
                    string authorization = "Bearer " + token;

                    // determine grid region
                    RegionQueryResult regionResult = JsonConvert.DeserializeObject<RegionQueryResult>(await GetStringAsync("https://api.watttime.org/v3/region-from-loc?latitude=" + latitude + "&longitude=" + longitude + "&signal_type=co2_moer", authorization).ConfigureAwait(false));

                    // get the carbon intensity
                    string content = await GetStringAsync("https://api.watttime.org/v3/forecast?region=" + regionResult.region + "&signal_type=co2_moer&horizon_hours=0", authorization).ConfigureAwait(false);
                    WattTimeQueryResult result = JsonConvert.DeserializeObject<WattTimeQueryResult>(content);

                    // convert from lbs/MWh to g/KWh
                    intensity.data[0].intensity.actual = (int)(result.data[0].value * 453.592f / 1000.0f);
                }
                catch (Exception ex)
                {
                    Console.WriteLine("GetCarbonIntensity: " + ex.Message);

                    // set an average and return this instead
                    intensity.data[0].intensity.actual = 500;
                }
            }
            else
            {
                // set an average and return this instead
                intensity.data[0].intensity.actual = 500;
            }

            return intensity;
        }

        private static async Task<string> GetStringAsync(string url, string authorization)
        {
            using HttpRequestMessage request = new(HttpMethod.Get, url);
            request.Headers.Add("Authorization", authorization);

            using HttpResponseMessage response = await _webClient.SendAsync(request).ConfigureAwait(false);
            return await response.Content.ReadAsStringAsync().ConfigureAwait(false);
        }
    }
}
