
using Azure.Identity;
using Kusto.Data;
using Kusto.Data.Common;
using Kusto.Data.Net.Client;
using System.Data;
using System.Diagnostics;
using UA_DataProcessor.Interfaces;

namespace Opc.Ua.Data.Processor
{
    public class ADXDataService : IDataService
    {
        private ICslQueryProvider _queryProvider = null;

        public void Connect()
        {
            // connect to ADX cluster
            string adxClusterName = Environment.GetEnvironmentVariable("ADX_HOST");
            string adxDBName = Environment.GetEnvironmentVariable("ADX_DB");
            string adxAppID = Environment.GetEnvironmentVariable("ADX_APPLICATION_ID");
            string adxTenantId = Environment.GetEnvironmentVariable("ADX_TENANT_ID");

            if (!string.IsNullOrEmpty(adxClusterName) && !string.IsNullOrEmpty(adxDBName))
            {
                KustoConnectionStringBuilder connectionString;
                if (string.IsNullOrEmpty(adxAppID))
                {
                    var credentialOptions = new DefaultAzureCredentialOptions();
                    if (!string.IsNullOrEmpty(adxTenantId))
                    {
                        credentialOptions.TenantId = adxTenantId;
                    }

                    connectionString = new KustoConnectionStringBuilder(adxClusterName, adxDBName)
                        .WithAadAzureTokenCredentialsAuthentication(new DefaultAzureCredential(credentialOptions));
                }
                else
                {
                    connectionString = new KustoConnectionStringBuilder(adxClusterName, adxDBName)
                        .WithAadUserManagedIdentity(adxAppID);
                }

                _queryProvider = KustoClientFactory.CreateCslQueryProvider(connectionString);
            }
        }

        public void Dispose()
        {
            if (_queryProvider != null)
            {
                _queryProvider.Dispose();
                _queryProvider = null;
            }
        }

        public Dictionary<string, object> RunQuery(string query, bool multiRow = false)
        {
            Dictionary<string, object> values = new();

            ClientRequestProperties clientRequestProperties = new ClientRequestProperties()
            {
                ClientRequestId = Guid.NewGuid().ToString()
            };

            try
            {
                if (_queryProvider != null)
                {
                    using (IDataReader reader = _queryProvider.ExecuteQuery(query, clientRequestProperties))
                    {
                        while (reader.Read())
                        {
                            if (multiRow)
                            {
                                // one entry per row: the first column is the name, the second one its value
                                if (!reader.IsDBNull(0) && !reader.IsDBNull(1))
                                {
                                    values[reader.GetValue(0).ToString()] = reader.GetValue(1);
                                }

                                continue;
                            }

                            for (int i = 0; i < reader.FieldCount; i++)
                            {
                                try
                                {
                                    if (reader.GetValue(i) != null)
                                    {
                                        values[reader.GetName(i)] = reader.GetValue(i);
                                    }
                                }
                                catch (Exception ex)
                                {
                                    Debug.WriteLine(ex.Message);

                                    // ignore this field and move on
                                }
                            }
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine("RunADXQuery: " + ex.Message);
            }

            return values;
        }
    }
}
