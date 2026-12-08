module.exports = {
  apps: [
    {
      name: 'option-tick-recorder',
      script: 'src/server.js',
      env: {
        NODE_ENV: 'production'
      },
      max_memory_restart: '350M',
      time: true
    }
  ]
};
