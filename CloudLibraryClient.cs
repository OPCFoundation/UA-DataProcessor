using Opc.Ua.Cloud.Client.Models;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Xml.Linq;

namespace Opc.Ua.Data.Processor
{
    public class CloudLibraryClient
    {
        private static readonly XNamespace UANodeSetNamespace = "http://opcfoundation.org/UA/2011/03/UANodeSet.xsd";

        private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

        private readonly HttpClient _webClient = new HttpClient()
        {
            BaseAddress = new Uri(Environment.GetEnvironmentVariable("UA_CLOUD_LIBRARY_URL")),
            DefaultRequestHeaders =
            {
                Authorization = new AuthenticationHeaderValue("Basic", Convert.ToBase64String(Encoding.UTF8.GetBytes(Environment.GetEnvironmentVariable("UA_CLOUD_LIBRARY_USERNAME") + ":" + Environment.GetEnvironmentVariable("UA_CLOUD_LIBRARY_PASSWORD"))))
            }
        };

        // model URI per nodeset file, so that uploading a value set doesn't load and parse the whole nodeset each time
        private readonly Dictionary<string, string> _modelUris = new();

        // value set identifiers by name for each nodeset, as of the last time the list was downloaded; the Cloud Library
        // can only list all value sets of a nodeset, which gets too large to download for every upload
        private readonly Dictionary<string, Dictionary<string, Guid>> _valueSetIds = new();

        private record ValueSetSummary(Guid Id, string NodesetIdentifier, string Name, bool IsPublished);

        private const string DppBaseNodesetFile = "./Opc.Ua.DigitalProductPassport.NodeSet2.xml";

        // makes sure the Digital Product Passport base nodeset, which all DPP nodesets depend on, is available in the Cloud Library
        public string EnsureDppBaseNodesetExists()
        {
            return EnsureNodesetExists(DppBaseNodesetFile, "DigitalProductPassport", "OPC UA Digital Product Passport base model");
        }

        // makes sure the nodeset is available in the Cloud Library (uploading it if it isn't) and returns its identifier
        public string EnsureNodesetExists(string nodesetFile, string title, string description)
        {
            string nodesetXml = File.ReadAllText(nodesetFile);
            string namespaceUri = GetModelUri(nodesetXml);

            string identifier = FindNodesetIdentifier(namespaceUri);
            if (identifier != null)
            {
                Console.WriteLine(DateTime.UtcNow.ToString("o") + " Nodeset " + namespaceUri + " already in Cloud Library (identifier " + identifier + ")");
                return identifier;
            }

            UANameSpace nameSpace = new() {
                Title = title,
                License = "MIT",
                CopyrightText = "OPC Foundation",
                Description = description
            };
            nameSpace.Nodeset.NodesetXml = nodesetXml;

            // the publication date and version must match the released spec, so take them from the nodeset's Model element
            XElement model = GetModel(nodesetXml);
            nameSpace.Nodeset.NamespaceUri = new Uri(namespaceUri);
            nameSpace.Nodeset.Version = model.Attribute("Version")?.Value ?? string.Empty;
            if (DateTime.TryParse(model.Attribute("PublicationDate")?.Value, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out DateTime publicationDate))
            {
                nameSpace.Nodeset.PublicationDate = publicationDate;
            }

            HttpResponseMessage response = _webClient.Send(new HttpRequestMessage(HttpMethod.Put, "infomodel/upload?overwrite=false") {
                Content = new StringContent(Newtonsoft.Json.JsonConvert.SerializeObject(nameSpace), Encoding.UTF8, "application/json")
            });

            if (!response.IsSuccessStatusCode)
            {
                Console.WriteLine("Error uploading nodeset " + namespaceUri + " to Cloud Library: " + response.StatusCode.ToString() + " " + response.Content.ReadAsStringAsync().GetAwaiter().GetResult());
                return null;
            }

            Console.WriteLine("Successfully uploaded nodeset " + namespaceUri + " to Cloud Library");

            identifier = FindNodesetIdentifier(namespaceUri);
            if (identifier != null)
            {
                ApproveNodeset(identifier, title);
            }

            return identifier;
        }

        private void ApproveNodeset(string identifier, string name)
        {
            HttpResponseMessage response = _webClient.Send(new HttpRequestMessage(HttpMethod.Put, "approval/" + Uri.EscapeDataString(identifier) + "?name=" + Uri.EscapeDataString(name)));
            if (!response.IsSuccessStatusCode)
            {
                Console.WriteLine("Error approving nodeset " + name + " (identifier " + identifier + ") in Cloud Library: " + response.StatusCode.ToString() + " " + response.Content.ReadAsStringAsync().GetAwaiter().GetResult());
                return;
            }

            Console.WriteLine(DateTime.UtcNow.ToString("o") + " Successfully approved nodeset " + name + " (identifier " + identifier + ") in Cloud Library");
        }

        // creates (or reuses) a value set for the nodeset, writes the values into it and publishes it as a DPP
        public bool UploadPublishedValueSet(string nodesetFile, string nodesetIdentifier, string name, string description, Dictionary<string, string> values)
        {
            Console.WriteLine(DateTime.UtcNow.ToString("o") + " Uploading DPP " + name + " to Cloud Library...");

            Guid? valueSetId = CreateOrGetValueSet(nodesetIdentifier, name, description);
            if (valueSetId == null)
            {
                return false;
            }

            // values are keyed by expanded NodeId (local keys may be "i=N" or "ns=1;i=N")
            if (!_modelUris.TryGetValue(nodesetFile, out string namespaceUri))
            {
                namespaceUri = GetModelUri(File.ReadAllText(nodesetFile));
                _modelUris[nodesetFile] = namespaceUri;
            }

            Dictionary<string, string> expandedValues = values.ToDictionary(v => "nsu=" + namespaceUri + ";" + (v.Key.StartsWith("ns=1;") ? v.Key.Substring(5) : v.Key), v => v.Value);

            HttpResponseMessage response = _webClient.Send(new HttpRequestMessage(HttpMethod.Put, "valuesets/" + valueSetId + "/values") {
                Content = new StringContent(JsonSerializer.Serialize(new { values = expandedValues }), Encoding.UTF8, "application/json")
            });

            if (!response.IsSuccessStatusCode)
            {
                Console.WriteLine("Error writing values to value set " + name + ": " + response.StatusCode.ToString() + " " + response.Content.ReadAsStringAsync().GetAwaiter().GetResult());
                if (response.StatusCode == HttpStatusCode.NotFound)
                {
                    // the value set was deleted and recreated since we downloaded the list, so download it again next time
                    _valueSetIds.Remove(nodesetIdentifier);
                }

                return false;
            }

            response = _webClient.Send(new HttpRequestMessage(HttpMethod.Post, "valuesets/" + valueSetId + "/publish"));
            if (!response.IsSuccessStatusCode)
            {
                Console.WriteLine("Error publishing value set " + name + ": " + response.StatusCode.ToString() + " " + response.Content.ReadAsStringAsync().GetAwaiter().GetResult());
                return false;
            }

            Console.WriteLine(DateTime.UtcNow.ToString("o") + " Successfully uploaded and published DPP " + name + " (value set " + valueSetId + ", " + values.Count + " values) to Cloud Library");
            return true;
        }

        private Guid? CreateOrGetValueSet(string nodesetIdentifier, string name, string description)
        {
            HttpResponseMessage response = _webClient.Send(new HttpRequestMessage(HttpMethod.Post, "valuesets") {
                Content = new StringContent(JsonSerializer.Serialize(new { nodesetIdentifier, name, description }), Encoding.UTF8, "application/json")
            });

            if (response.StatusCode == HttpStatusCode.Conflict)
            {
                // a set with this name already exists for the nodeset, so reuse it
                return FindValueSet(nodesetIdentifier, name);
            }
            else if (response.IsSuccessStatusCode)
            {
                return JsonSerializer.Deserialize<ValueSetSummary>(response.Content.ReadAsStringAsync().GetAwaiter().GetResult(), JsonOptions)?.Id;
            }

            Console.WriteLine("Error creating value set " + name + " in Cloud Library: " + response.StatusCode.ToString());
            return null;
        }

        private Guid? FindValueSet(string nodesetIdentifier, string name)
        {
            if (_valueSetIds.TryGetValue(nodesetIdentifier, out Dictionary<string, Guid> valueSetIds) && valueSetIds.TryGetValue(name, out Guid id))
            {
                return id;
            }

            // read the list as a stream, it can be tens of megabytes
            using HttpResponseMessage response = _webClient.Send(new HttpRequestMessage(HttpMethod.Get, "valuesets?nodesetIdentifier=" + Uri.EscapeDataString(nodesetIdentifier)), HttpCompletionOption.ResponseHeadersRead);
            if (!response.IsSuccessStatusCode)
            {
                Console.WriteLine("Error reading value sets from Cloud Library: " + response.StatusCode.ToString());
                return null;
            }

            valueSetIds = new();
            using Stream stream = response.Content.ReadAsStream();
            foreach (ValueSetSummary valueSet in JsonSerializer.DeserializeAsyncEnumerable<ValueSetSummary>(stream, JsonOptions).ToBlockingEnumerable())
            {
                valueSetIds[valueSet.Name] = valueSet.Id;
            }

            _valueSetIds[nodesetIdentifier] = valueSetIds;

            if (valueSetIds.TryGetValue(name, out id))
            {
                return id;
            }

            Console.WriteLine("Error: value set " + name + " already exists in Cloud Library but is not in its list");
            return null;
        }

        private string FindNodesetIdentifier(string namespaceUri)
        {
            HttpResponseMessage response = _webClient.Send(new HttpRequestMessage(HttpMethod.Get, "infomodel/namespaces"));
            if (!response.IsSuccessStatusCode)
            {
                Console.WriteLine("Error reading namespaces from Cloud Library: " + response.StatusCode.ToString());
                return null;
            }

            // each entry has the format "<namespaceUri>,<identifier>"
            string[] namespaces = JsonSerializer.Deserialize<string[]>(response.Content.ReadAsStringAsync().GetAwaiter().GetResult()) ?? [];
            string match = namespaces.FirstOrDefault(n => n.Split(',')[0].Equals(namespaceUri, StringComparison.Ordinal));

            return match?.Split(',').ElementAtOrDefault(1);
        }

        private static XElement GetModel(string nodesetXml)
        {
            return XDocument.Parse(nodesetXml).Root
                .Element(UANodeSetNamespace + "Models")
                .Element(UANodeSetNamespace + "Model");
        }

        private static string GetModelUri(string nodesetXml)
        {
            return GetModel(nodesetXml).Attribute("ModelUri").Value;
        }
    }
}
