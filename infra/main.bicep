targetScope = 'resourceGroup'

@description('Globally unique Event Hubs namespace name.')
param namespaceName string
param location string = resourceGroup().location
param hubName string = 'copilot-usage'
param consumerGroupName string = 'payload-inspector'

resource ns 'Microsoft.EventHub/namespaces@2026-01-01' = {
  name: namespaceName
  location: location
  sku: {
    name: 'Standard'
    tier: 'Standard'
    capacity: 1
  }
  properties: {
    isAutoInflateEnabled: false
    minimumTlsVersion: '1.2'
    publicNetworkAccess: 'Enabled'
    disableLocalAuth: false
  }
}

resource hub 'Microsoft.EventHub/namespaces/eventhubs@2026-01-01' = {
  parent: ns
  name: hubName
  properties: {
    partitionCount: 2
    messageRetentionInDays: 1
    status: 'Active'
  }
}

resource consumer 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2026-01-01' = {
  parent: hub
  name: consumerGroupName
  properties: {}
}

resource sender 'Microsoft.EventHub/namespaces/eventhubs/authorizationRules@2026-01-01' = {
  parent: hub
  name: 'github-send'
  properties: {
    rights: [
      'Send'
    ]
  }
}

output namespaceHost string = '${ns.name}.servicebus.windows.net'
output hubResourceId string = hub.id
output consumerGroup string = consumer.name
output sendPolicyName string = sender.name
